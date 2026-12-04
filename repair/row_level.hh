/*
 * Copyright (C) 2018-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <array>
#include <cmath>
#include <limits>
#include <tuple>
#include <unordered_map>
#include "utils/hash.hh"

#include <vector>
#include "gms/gossip_address_map.hh"
#include "gms/inet_address.hh"
#include "node_ops/node_ops_ctl.hh"
#include "repair/repair.hh"
#include "repair/task_manager_module.hh"
#include "service/tablet_operation.hh"
#include "service/topology_guard.hh"
#include "tasks/task_manager.hh"
#include "locator/abstract_replication_strategy.hh"
#include <seastar/core/sharded.hh>
#include <seastar/util/bool_class.hh>
#include <seastar/core/rwlock.hh>
#include "utils/user_provided_param.hh"
#include "locator/tablet_metadata_guard.hh"
#include "utils/chunked_vector.hh"
#include "utils/disk_space_monitor.hh"

using namespace seastar;

class row_level_repair_gossip_helper;

namespace service {
struct topology_state_machine;
class migration_manager;
class storage_proxy;
}

namespace db {

class cluster_config_manager;
class system_keyspace;
class system_distributed_keyspace;
class batchlog_manager;

namespace view {
class view_building_worker;
}

}

namespace gms {
    class gossiper;
}

struct small_table_optimization_params {
    locator::effective_replication_map_ptr erm;
};

class repair_meta;

using repair_meta_ptr = shared_ptr<repair_meta>;

struct shard_config {
    unsigned shard;
    unsigned shard_count;
    unsigned ignore_msb;
};

class repair_history {
public:
    std::unordered_map<table_id, std::unordered_map<dht::token_range, size_t>> finished_ranges;
    gc_clock::time_point repair_time = gc_clock::time_point::max();
};

class node_ops_metrics {
    shared_ptr<repair::task_manager_module> _module;
public:
    node_ops_metrics(shared_ptr<repair::task_manager_module> module);

    uint64_t bootstrap_total_ranges{0};
    uint64_t bootstrap_finished_ranges{0};
    uint64_t replace_total_ranges{0};
    uint64_t replace_finished_ranges{0};
    uint64_t rebuild_total_ranges{0};
    uint64_t rebuild_finished_ranges{0};
    uint64_t decommission_total_ranges{0};
    uint64_t decommission_finished_ranges{0};
    uint64_t removenode_total_ranges{0};
    uint64_t removenode_finished_ranges{0};
    uint64_t repair_total_ranges_sum{0};
    uint64_t repair_finished_ranges_sum{0};
private:
    seastar::metrics::metric_groups _metrics;
public:
    float bootstrap_finished_percentage();
    float replace_finished_percentage();
    float rebuild_finished_percentage();
    float decommission_finished_percentage();
    float removenode_finished_percentage();
    float repair_finished_percentage();
};

using host2ip_t = std::function<future<gms::inet_address> (locator::host_id)>;

struct repair_task_progress {
    size_t requested;
    size_t finished;
    table_id table_uuid;
    float progress() const {
        return requested == 0 ? 1.0 : float(finished) / requested;
    }
};

class repair_service : public seastar::peering_sharded_service<repair_service> {
public:
    // Row hash differences a repair of a table measured between two hosts' rows
    // (the master's at compare time, or another follower's) in the last rounds
    // where the follower differed from the master, zeros included. Sizes the
    // first sketch of a round. Kept for the process lifetime, so the next repair
    // of the table starts from what the last one saw. Empty means unknown.
    struct sketch_history {
        std::array<uint32_t, 4> diffs{};
        uint8_t next = 0;
        uint8_t count = 0;
        void record(size_t d) {
            diffs[next++ % diffs.size()] = std::min<size_t>(d, std::numeric_limits<uint32_t>::max() / 4);
            count = std::min<uint8_t>(count + 1, diffs.size());
        }
        bool known() const {
            return count > 0;
        }
        // 1.5 cells per differing hash, at least 256. The k=4 decode fails under
        // 0.2% of the time at 1.5x from 256 differences up, and a failed decode is
        // retried with a sketch sized from its own estimate.
        uint32_t cells() const {
            uint32_t d = 0;
            for (unsigned i = 0; i < count; ++i) {
                d = std::max(d, diffs[i]);
            }
            return std::max<uint32_t>(256, d + d / 2);
        }
    };
    // The difference between two hosts' rows is symmetric, so the pair is
    // unordered: the same history serves whichever of the two is the master.
    // A later call can clear the map, so the reference must not be held across a yield.
    sketch_history& get_sketch_history(table_id t, locator::host_id a, locator::host_id b) {
        auto pair = std::make_tuple(std::min(a, b), std::max(a, b));
        // Entries of dropped tables and departed hosts are never removed; bound
        // the number of host pairs over all tables.
        if (_sketch_history_pairs >= max_sketch_history_pairs) {
            auto it = _sketch_history.find(t);
            if (it == _sketch_history.end() || !it->second.contains(pair)) {
                _sketch_history.clear();
                _sketch_history_pairs = 0;
            }
        }
        auto [it, inserted] = _sketch_history[t].try_emplace(pair);
        _sketch_history_pairs += inserted;
        return it->second;
    }

    struct config {
        utils::updateable_value<bool> enable_small_table_optimization_for_rbno = utils::updateable_value<bool>(true);
        utils::updateable_value<bool> enable_repair_row_hash_sketch = utils::updateable_value<bool>(true);
        utils::updateable_value<uint64_t> small_table_optimization_for_rbno_max_table_size = utils::updateable_value<uint64_t>(1073741824);
        utils::updateable_value<uint32_t> repair_hints_batchlog_flush_cache_time_in_ms = utils::updateable_value<uint32_t>(60*1000);
        utils::updateable_value<double> repair_partition_count_estimation_ratio = utils::updateable_value<double>(0.1);
        utils::updateable_value<float> critical_disk_utilization_level = utils::updateable_value<float>(0.98);
        utils::updateable_value<uint64_t> repair_multishard_reader_buffer_hint_size = utils::updateable_value<uint64_t>(1024 * 1024);
        utils::updateable_value<uint64_t> repair_multishard_reader_enable_read_ahead = utils::updateable_value<uint64_t>(0);
    };

private:
    std::unordered_map<table_id, std::unordered_map<std::tuple<locator::host_id, locator::host_id>, sketch_history, utils::tuple_hash>> _sketch_history;
    static constexpr size_t max_sketch_history_pairs = 16384;
    size_t _sketch_history_pairs = 0;
    sharded<service::topology_state_machine>& _tsm;
    sharded<gms::gossiper>& _gossiper;
    netw::messaging_service& _messaging;
    sharded<replica::database>& _db;
    sharded<service::storage_proxy>& _sp;
    sharded<db::batchlog_manager>& _bm;
    sharded<db::system_keyspace>& _sys_ks;
    db::view::view_builder& _view_builder;
    sharded<db::view::view_building_worker>& _view_building_worker;
    shared_ptr<repair::task_manager_module> _repair_module;
    service::migration_manager& _mm;
    sharded<db::cluster_config_manager>& _cluster_config;
    node_ops_metrics _node_ops_metrics;
    std::unordered_map<node_repair_meta_id, repair_meta_ptr> _repair_metas;
    uint32_t _next_repair_meta_id = 0;  // used only on shard 0

    std::unordered_map<tasks::task_id, repair_history> _finished_ranges_history;

    shared_ptr<row_level_repair_gossip_helper> _gossip_helper;
    uint32_t _disabled_repair_tablet_count = 0;

    // Possible states in which the repair service can be found.
    //
    // none: started, but not yet enabled. Once the repair service moves out of "none", it can
    //       never legally move back
    // stopped: stop() was called. The repair service will never be enabled or disabled again
    //          and can no longer be used
    // running: running, started and enabled at least once. Whether new repair requests are
    //          accepted or not is determined by the counter
    enum class state { none, stopped, running };
    // The repair service is initiated in the none state. It is moved to the running state when
    // start() is invoked and the service is immediately enabled.
    state _state = state::none;
    uint32_t _disabled_state_count = 0;

    size_t _max_repair_memory;
    seastar::semaphore _memory_sem;
    seastar::named_semaphore _load_parallelism_semaphore = {16, named_semaphore_exception_factory{"Load repair history parallelism"}};

    utils::disk_space_monitor::subscription _out_of_space_subscription;

    future<> _load_history_done = make_ready_future<>();

    mutable std::default_random_engine _random_engine{std::random_device{}()};

    future<> init_ms_handlers();
    future<> uninit_ms_handlers();
    bool discard_unreplayed_hints_enabled() const;

    seastar::semaphore _flush_hints_batchlog_sem{1};
    gc_clock::time_point _flush_hints_batchlog_time;
    struct flush_hints_result {
        bool flushed = false;
        gc_clock::time_point flush_time;
    };
    // Flushes hints and batchlog on all nodes if one of the tables uses
    // repair-mode tombstone gc, or if force is set.
    future<flush_hints_result> flush_hints(repair_uniq_id id,
            sstring keyspace, std::vector<sstring> cfs,
            std::unordered_set<locator::host_id> ignore_nodes, abort_source& as, bool force);

    config _config;
    static config default_config() { return {}; }

public:
    std::unordered_map<locator::global_tablet_id, std::vector<seastar::rwlock::holder>> _repair_compaction_locks;

public:
    repair_service(sharded<service::topology_state_machine>& tsm,
            sharded<gms::gossiper>& gossiper,
            netw::messaging_service& ms,
            sharded<replica::database>& db,
            sharded<service::storage_proxy>& sp,
            sharded<db::batchlog_manager>& bm,
            sharded<db::system_keyspace>& sys_ks,
            db::view::view_builder& vb,
            sharded<db::view::view_building_worker>& vbw,
            tasks::task_manager& tm,
            service::migration_manager& mm,
            sharded<db::cluster_config_manager>& ccm,
            size_t max_repair_memory,
            repair_service::config cfg = default_config()
            );
    ~repair_service();
    future<> start(utils::disk_space_monitor* dsm);
    future<> stop();

    const config& get_config() const noexcept { return _config; }

    // shutdown() stops all ongoing repairs started on this node (and
    // prevents any further repairs from being started). It returns a future
    // saying when all repairs have stopped, and attempts to stop them as
    // quickly as possible (we do not wait for repairs to finish but rather
    // stop them abruptly).
    future<> shutdown();

    // Enable the repair service.
    void enable();

    // Abort all running local repairs and moves the repair service into disabled state.
    // The repair service is still alive after drain, i.e. accepts global repair requests
    // but it will not accept new local repairs unless it is moved back to enabled state.
    future<> drain();

    bool is_disabled() const { return _state != state::running || _disabled_state_count > 0; }

    future<std::optional<gc_clock::time_point>> update_history(tasks::task_id repair_id, table_id table_id, dht::token_range range, gc_clock::time_point repair_time, bool is_tablet);
    future<> cleanup_history(tasks::task_id repair_id);
    future<> load_history();

    // Repair a single local range, multiple column families.
    // Comparable to RepairSession in Origin
    future<> repair_range(shard_repair_state& rstate, const dht::token_range& range, table_info table, gc_clock::time_point flush_time);

    // Repair the given shard_repair_state's ranges for all its tables, in limited
    // parallelism.
    future<> do_repair_ranges(shard_repair_state& rstate, gc_clock::time_point flush_time);

    future<int> do_repair_start(gms::gossip_address_map& addr_map, sstring keyspace, std::unordered_map<sstring, sstring> options_map);

    // The tokens are the tokens assigned to the bootstrap node.
    // all repair-based node operation entry points must be called on shard 0
    future<> bootstrap_with_repair(locator::token_metadata_ptr tmptr, std::unordered_set<dht::token> bootstrap_tokens, service::frozen_topology_guard frozen_topology_guard);
    future<> decommission_with_repair(locator::token_metadata_ptr tmptr, service::frozen_topology_guard frozen_topology_guard);
    future<> removenode_with_repair(locator::token_metadata_ptr tmptr, locator::host_id leaving_node, shared_ptr<node_ops_info> ops, service::frozen_topology_guard frozen_topology_guard);
    future<> rebuild_with_repair(std::unordered_map<sstring, locator::static_effective_replication_map_ptr> ks_erms, locator::token_metadata_ptr tmptr, utils::optional_param source_dc, service::frozen_topology_guard frozen_topology_guard);
    future<> replace_with_repair(std::unordered_map<sstring, locator::static_effective_replication_map_ptr> ks_erms, locator::token_metadata_ptr tmptr, std::unordered_set<dht::token> replacing_tokens, std::unordered_set<locator::host_id> ignore_nodes, locator::host_id replaced_node, service::frozen_topology_guard frozen_topology_guard);
private:
    future<> do_decommission_removenode_with_repair(locator::token_metadata_ptr tmptr, locator::host_id leaving_node, shared_ptr<node_ops_info> ops, streaming::stream_reason reason, service::frozen_topology_guard frozen_topology_guard);

    future<> do_rebuild_replace_with_repair(std::unordered_map<sstring, locator::static_effective_replication_map_ptr> ks_erms, locator::token_metadata_ptr tmptr, sstring op, utils::optional_param source_dc, streaming::stream_reason reason, service::frozen_topology_guard frozen_topology_guard, std::unordered_set<locator::host_id> ignore_nodes = {}, locator::host_id replaced_node = {});

    // Must be called on shard 0
    future<> sync_data_using_repair(sstring keyspace,
            locator::effective_replication_map_ptr erm,
            dht::token_range_vector ranges,
            std::unordered_map<dht::token_range, repair_neighbors> neighbors,
            streaming::stream_reason reason,
            shared_ptr<node_ops_info> ops_info,
            service::frozen_topology_guard frozen_topology_guard);

    future<> reset_node_ops_progress(streaming::stream_reason reason);

public:
    future<gc_clock::time_point> repair_tablet(gms::gossip_address_map& addr_map, locator::tablet_metadata_guard& guard, locator::global_tablet_id gid, tasks::task_info global_tablet_repair_task_info, service::frozen_topology_guard topo_guard, std::optional<locator::tablet_replica_set> rebuild_replicas, locator::tablet_transition_stage stage, service::tablet_repair_flush_info flush);

private:
    struct tablet_repair_result {
        gc_clock::time_point flush_time;
        bool should_flush_and_flush_failed;
    };
    future<tablet_repair_result> run_tablet_repair(sstring keyspace, std::vector<sstring> tables, std::vector<tablet_repair_task_meta> metas, std::optional<int> ranges_parallelism, service::frozen_topology_guard topo_guard, service::tablet_repair_flush_info flush, tablet_repair_sched_info sched_info, streaming::stream_reason reason, tasks::task_info parent_data, repair_uniq_id id);
    future<> run_user_requested_repair(lw_shared_ptr<locator::global_static_effective_replication_map> germs, std::vector<sstring> cfs, dht::token_range_vector ranges, std::vector<sstring> hosts, std::vector<sstring> data_centers, std::unordered_set<locator::host_id> ignore_nodes, bool small_table_optimization, std::optional<int> ranges_parallelism, abort_source& as, sstring keyspace, tasks::task_info parent_data, repair_uniq_id id);
    future<> run_data_sync_repair(size_t& cfs_size, dht::token_range_vector ranges, std::unordered_map<dht::token_range, repair_neighbors> neighbors, streaming::stream_reason reason, abort_source& as, service::frozen_topology_guard frozen_topology_guard, sstring keyspace, tasks::task_info task_data, repair_uniq_id id);

public:
    future<std::optional<repair_task_progress>> get_tablet_repair_task_progress(tasks::task_id task_uuid);

private:

    future<repair_update_system_table_response> repair_update_system_table_handler(
            gms::inet_address from,
            repair_update_system_table_request req);

    future<repair_flush_hints_batchlog_response> repair_flush_hints_batchlog_handler(
            gms::inet_address from,
            repair_flush_hints_batchlog_request req);

public:
    netw::messaging_service& get_messaging() noexcept { return _messaging; }
    sharded<replica::database>& get_db() noexcept { return _db; }
    service::migration_manager& get_migration_manager() noexcept { return _mm; }
    db::view::view_builder& get_view_builder() noexcept { return _view_builder; }
    sharded<db::view::view_building_worker>& get_view_building_worker() noexcept { return _view_building_worker; }
    gms::gossiper& get_gossiper() noexcept { return _gossiper.local(); }
    size_t max_repair_memory() const { return _max_repair_memory; }
    seastar::semaphore& memory_sem() { return _memory_sem; }
    locator::host_id my_host_id() const noexcept;

    repair::task_manager_module& get_repair_module() noexcept {
        return *_repair_module;
    }

    const node_ops_metrics& get_metrics() const noexcept {
        return _node_ops_metrics;
    };
    node_ops_metrics& get_metrics() noexcept {
        return _node_ops_metrics;
    };

    // returns a vector with the ids of the active repairs
    future<std::vector<int>> get_active_repairs();

    // returns the status of repair task `id`
    future<repair_status> get_status(int id);

    // If the repair job is finished (SUCCESSFUL or FAILED), it returns immediately.
    // It blocks if the repair job is still RUNNING until timeout.
    future<repair_status> await_completion(int id, std::chrono::steady_clock::time_point timeout);

    // Abort all the repairs
    future<> abort_all();

    std::unordered_map<node_repair_meta_id, repair_meta_ptr>& repair_meta_map() noexcept {
        return _repair_metas;
    }

    repair_meta_ptr get_repair_meta(locator::host_id from, uint32_t repair_meta_id);

    future<>
    insert_repair_meta(
            locator::host_id from_id,
            uint32_t src_cpu_id,
            uint32_t repair_meta_id,
            dht::token_range range,
            row_level_diff_detect_algorithm algo,
            uint64_t max_row_buf_size,
            uint64_t seed,
            shard_config master_node_shard_config,
            table_schema_version schema_version,
            streaming::stream_reason reason,
            gc_clock::time_point compaction_time,
            abort_source& as,
            service::frozen_topology_guard topo_guard,
            std::optional<int64_t> repaired_at,
            locator::tablet_repair_incremental_mode incremental_mode,
            bool explicit_dst_cpu_id);

    future<>
    remove_repair_meta(const locator::host_id& from,
            uint32_t repair_meta_id,
            sstring ks_name,
            sstring cf_name,
            dht::token_range range,
            bool mark_incremental_repair);

    future<> remove_repair_meta(locator::host_id from);

    future<> remove_repair_meta();

    future<uint32_t> get_next_repair_meta_id();

    void on_cleanup_for_drop_table(const table_id& id);
};

class shard_repair_state;
using repair_master = bool_class<class repair_master_tag>;
class partition_key_and_mutation_fragments;
using repair_rows_on_wire = std::list<partition_key_and_mutation_fragments>;
class repair_row;
class repair_hasher;
class decorated_key_with_hash;
class mutation_fragment;
class repair_writer;

future<> repair_cf_range_row_level(shard_repair_state& rstate,
        sstring cf_name, table_id table_id, dht::token_range range,
        const std::vector<locator::host_id>& all_peer_nodes, gc_clock::time_point flush_time);
future<std::list<repair_row>> to_repair_rows_list(repair_rows_on_wire rows,
        schema_ptr s, uint64_t seed, repair_master is_master,
        reader_permit permit, repair_hasher hasher);
// False for fragments repair makes no row from: partition end, and partition start without a tombstone.
bool makes_repair_row(const mutation_fragment& mf);
// The row repair builds from a fragment it read from disk; dk is the current partition, never null.
repair_row make_repair_row_from_disk(
        const lw_shared_ptr<const decorated_key_with_hash>& dk, repair_hasher& hasher, const schema& s, const mutation_fragment& mf);
void flush_rows(schema_ptr s, std::list<repair_row>& rows, lw_shared_ptr<repair_writer>& writer, std::optional<small_table_optimization_params> small_table_optimization = std::nullopt, repair_meta* rm = nullptr);

// A struct to hold the first and last token of a tablet.
struct tablet_token_range {
    int64_t first_token;
    int64_t last_token;
};

// Function to count the number of ranges in ranges1 covered by the merged ranges of ranges2.
future<size_t> count_finished_tablets(utils::chunked_vector<tablet_token_range> ranges1, utils::chunked_vector<tablet_token_range> ranges2);

// Stride of the extension of a sketch that did not decode, as a multiple of
// its cells: 1.7 cells per differing hash of its estimate, which covers the
// estimate's 1% lower quantile of 0.8 at 256 cells for the 1.3 to 1.4 cells
// per hash the decode needs; at least 2.
inline uint32_t repair_sketch_extension_stride(size_t failed_cells, size_t estimated_diff) {
    double stride = std::ceil(1.7 * estimated_diff / failed_cells);
    return uint32_t(std::clamp<double>(stride, 2, 1 << 16));
}

struct decoded_row_hashes {
    repair_hash_set hashes;
    size_t diff_size; // size of the symmetric difference with the reference set
};

// Rebuilds a peer's row hashes from its sketch and `reference`, a set of row
// hashes close to the peer's. Accepts the result only if the peeled difference is
// consistent with the reference and the rebuilt set reproduces the peer's combined
// hash; nullopt otherwise. If given, `estimated_diff` receives the sketch's own
// estimate of the symmetric difference, which is valid even when decoding fails.
future<std::optional<decoded_row_hashes>> decode_peer_row_hashes(const repair_hash_set& reference, repair_hash_sketch peer_sketch,
        repair_hash peer_combined_hash, size_t* estimated_diff = nullptr);

// Rebuilds a peer's row hashes from a reference set and the peeled difference of
// the peer's sketch minus a sketch of the reference set, with the same checks as
// decode_peer_row_hashes.
future<std::optional<decoded_row_hashes>> rebuild_peer_row_hashes(const repair_hash_set& reference, repair_hash_sketch::difference diff,
        repair_hash peer_combined_hash);
