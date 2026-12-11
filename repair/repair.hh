/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <stdexcept>
#include <unordered_map>
#include <exception>
#include <fmt/core.h>

#include <seastar/core/abort_source.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/sstring.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>

#include "gms/inet_address.hh"
#include "service/topology_guard.hh"
#include "streaming/stream_reason.hh"
#include "locator/abstract_replication_strategy.hh"
#include "replica/database_fwd.hh"
#include "schema/schema_fwd.hh"
#include "mutation/frozen_mutation.hh"
#include "utils/hash.hh"
#include "repair/hash.hh"
#include "repair/hash_sketch.hh"
#include "utils/stall_free.hh"
#include "repair/sync_boundary.hh"
#include "tasks/types.hh"
#include "gms/gossip_address_map.hh"

struct tablets_unsupported : std::runtime_error {
    tablets_unsupported() : std::runtime_error("tablets are not supported for this operation") {}
};

namespace tasks {
namespace repair {
class task_manager_module;
}
}

namespace replica {
class database;
}

class repair_service;
namespace db {
class cluster_config_manager;
    namespace view {
        class view_builder;
    }
}
namespace netw { class messaging_service; }
namespace service {
class migration_manager;
}
namespace gms { class gossiper; }

namespace locator { enum class tablet_repair_incremental_mode : uint8_t; }

class repair_exception : public std::exception {
private:
    sstring _what;
public:
    repair_exception(sstring msg) : _what(std::move(msg)) { }
    virtual const char* what() const noexcept override { return _what.c_str(); }
};

class repair_stopped_exception : public repair_exception {
public:
    repair_stopped_exception() : repair_exception("Repair stopped") { }
};

struct repair_uniq_id {
    // The integer ID used to identify a repair job. It is currently used by nodetool and http API.
    int id;
    // A UUID to identify a repair job.
    tasks::task_id task_id;

    tasks::task_id uuid() const noexcept {
        return task_id;
    }
};
std::ostream& operator<<(std::ostream& os, const repair_uniq_id& x);

// If the repair master sets the dst_cpu_id to repair_unspecified_shard. It
// means the repair master does not choose shard id for the repair follower.
// The repair follower should choose the shard id itself.
constexpr shard_id repair_unspecified_shard = shard_id(-1);

// NOTE: repair_start() can be run on any node, but starts a node-global
// operation.
// repair_start() starts the requested repair on this node. It returns an
// integer id which can be used to query the repair's status with
// repair_get_status(). The returned future<int> becomes available quickly,
// as soon as repair_get_status() can be used - it doesn't wait for the
// repair to complete.
// repair_start() repairs only vnode keyspaces.
future<int> repair_start(seastar::sharded<repair_service>& repair, sharded<gms::gossip_address_map>& am,
        sstring keyspace, std::unordered_map<sstring, sstring> options);

// TODO: Have repair_progress contains a percentage progress estimator
// instead of just "RUNNING".
enum class repair_status { RUNNING, SUCCESSFUL, FAILED };

enum class repair_checksum {
    legacy = 0,
    streamed = 1,
};

class repair_stats {
public:
    uint64_t round_nr = 0;
    uint64_t round_nr_fast_path_already_synced = 0;
    uint64_t round_nr_fast_path_same_combined_hashes= 0;
    uint64_t round_nr_slow_path = 0;

    uint64_t rpc_call_nr = 0;

    uint64_t tx_hashes_nr = 0;
    uint64_t rx_hashes_nr = 0;

    uint64_t tx_row_nr = 0;
    uint64_t rx_row_nr = 0;

    uint64_t tx_row_bytes = 0;
    uint64_t rx_row_bytes = 0;

    std::map<locator::host_id, uint64_t> row_from_disk_bytes;
    std::map<locator::host_id, uint64_t> row_from_disk_nr;

    std::map<locator::host_id, uint64_t> tx_row_nr_peer;
    std::map<locator::host_id, uint64_t> rx_row_nr_peer;

    lowres_clock::time_point start_time = lowres_clock::now();

public:
    void add(const repair_stats& o);
    sstring get_stats();
};

class repair_neighbors {
public:
    std::vector<locator::host_id> all;
    std::vector<locator::host_id> mandatory;
    std::unordered_map<locator::host_id, shard_id> shard_map;
    repair_neighbors() = default;
    explicit repair_neighbors(std::vector<locator::host_id> a)
        : all(std::move(a)) {
    }
    repair_neighbors(std::vector<locator::host_id> a, std::vector<locator::host_id> m)
        : all(std::move(a))
        , mandatory(std::move(m)) {
    }
    repair_neighbors(std::vector<locator::host_id> nodes, std::vector<shard_id> shards);
};

future<uint64_t> estimate_partitions(seastar::sharded<replica::database>& db, const sstring& keyspace,
        const sstring& cf, const dht::token_range& range);

// Return the total on-disk size (in bytes) of a table summed across all the
// shards of the local node. Returns 0 if the table does not exist locally.
future<uint64_t> local_table_on_disk_size(seastar::sharded<replica::database>& db, table_id table);


enum class repair_row_level_start_status: uint8_t {
    ok,
    no_such_column_family,
};

struct repair_row_level_start_response {
    repair_row_level_start_status status;
};

// Return value of the REPAIR_GET_SYNC_BOUNDARY RPC verb
struct get_sync_boundary_response {
    std::optional<repair_sync_boundary> boundary;
    repair_hash row_buf_combined_csum;
    // The current size of the row buf
    uint64_t row_buf_size;
    // The number of bytes this verb read from disk
    uint64_t new_rows_size;
    // The number of rows this verb read from disk
    uint64_t new_rows_nr;
};

// Return value of the REPAIR_GET_COMBINED_ROW_HASH RPC verb
using get_combined_row_hash_response = repair_hash;

// REPAIR_GET_COMBINED_ROW_HASH_AND_SKETCH: the master's own combined hash, and the
// sketch size it wants back.
struct repair_sketch_request {
    repair_hash master_hash;
    uint32_t cells;
};

// Its reply: the follower's combined hash, and a sketch of its working rows
// unless its hash matches the master's. The sketch has the requested cells, or
// repair_sketch_min_cells when that many would cost more than the full hash
// list, and is left out when the smallest costs more than the list too.
struct repair_sketch_response {
    repair_hash hash;
    std::optional<repair_hash_sketch> sketch;
};

struct node_repair_meta_id {
    locator::host_id ip;
    uint32_t repair_meta_id;
    bool operator==(const node_repair_meta_id& x) const {
        return x.ip == ip && x.repair_meta_id == repair_meta_id;
    }
};

// Represent a partition_key and frozen_mutation_fragments within the partition_key.
class partition_key_and_mutation_fragments {
    partition_key _key;
    utils::chunked_vector<frozen_mutation_fragment> _mfs;
    // When this is set to true, the receiver should use the last partition_key
    // sent by the sender and the partition_key _key will be an empty partition
    // key. This is used as an optimization to avoid sending the same
    // partition_key more than once.
    bool _use_last_partition_key = false;
public:
    partition_key_and_mutation_fragments()
        : _key(std::vector<bytes>() ) {
    }
    partition_key_and_mutation_fragments(partition_key key, utils::chunked_vector<frozen_mutation_fragment> mfs, bool use_last_partition_key)
        : _key(std::move(key))
        , _mfs(std::move(mfs))
        , _use_last_partition_key(use_last_partition_key) {
    }
    partition_key_and_mutation_fragments(utils::chunked_vector<frozen_mutation_fragment> mfs)
        : partition_key_and_mutation_fragments(partition_key::make_empty(), std::move(mfs), true) {
    }
    partition_key_and_mutation_fragments(partition_key key, utils::chunked_vector<frozen_mutation_fragment> mfs)
        : partition_key_and_mutation_fragments(std::move(key), std::move(mfs), false) {
    }
    const partition_key& get_key() const { return _key; }
    const utils::chunked_vector<frozen_mutation_fragment>& get_mutation_fragments() const { return _mfs; }
    partition_key& get_key() { return _key; }
    utils::chunked_vector<frozen_mutation_fragment>& get_mutation_fragments() { return _mfs; }
    void push_mutation_fragment(frozen_mutation_fragment mf) { _mfs.push_back(std::move(mf)); }
    future<> clear_gently() { return utils::clear_gently(_mfs); };
    bool use_last_partition_key() const { return _use_last_partition_key; }
};

using repair_row_on_wire = partition_key_and_mutation_fragments;
using repair_rows_on_wire = std::list<partition_key_and_mutation_fragments>;

enum class repair_stream_cmd : uint8_t {
    error,
    hash_data,
    row_data,
    end_of_current_hash_set,
    needs_all_rows,
    end_of_current_rows,
    get_full_row_hashes,
    put_rows_done,
};

struct repair_hash_with_cmd {
    repair_stream_cmd cmd;
    repair_hash hash;
};

struct repair_row_on_wire_with_cmd {
    repair_stream_cmd cmd;
    repair_row_on_wire row;
};

enum class row_level_diff_detect_algorithm : uint8_t {
    send_full_set,
    send_full_set_rpc_stream,
};

std::string_view format_as(row_level_diff_detect_algorithm);

struct repair_update_system_table_request {
    tasks::task_id repair_uuid;
    table_id table_uuid;
    sstring keyspace_name;
    sstring table_name;
    dht::token_range range;
    gc_clock::time_point repair_time;
};

struct repair_update_system_table_response {
};

struct repair_flush_hints_batchlog_request {
    tasks::task_id repair_uuid;
    std::list<gms::inet_address> unused;
    std::chrono::seconds hints_timeout;
    std::chrono::seconds batchlog_timeout;
    // A cached flush time can be up to the cache time old, which a caller with
    // a cache of its own would otherwise add to its own.
    bool skip_cache = false;
};

struct repair_flush_hints_batchlog_response {
    gc_clock::time_point flush_time;
};

// Asks node to flush its hints and batchlog and returns the time of that
// flush. Waits for the longer of the request's timeouts plus a margin, then
// fails with timed_out_error. The replica bounds itself by the timeouts in
// the request, counted from the request's arrival and covering its wait
// behind earlier requests, and logs its failure, so with the margin that
// failure wins over the caller's, and the caller times out only on a replica
// that is stuck or unreachable. Aborting as stops the wait early with the
// exception as carries.
future<gc_clock::time_point> flush_hints_batchlog_on_node(netw::messaging_service& ms, locator::host_id node, const repair_flush_hints_batchlog_request& req, abort_source& as);

// The timeout a flush request gives each node for its hints and for its
// batchlog, from the repair_hints_batchlog_flush_timeout_in_seconds cluster
// config option.
std::chrono::seconds repair_hints_batchlog_flush_timeout(const db::cluster_config_manager& ccm);

struct tablet_repair_task_meta {
    sstring keyspace_name;
    sstring table_name;
    table_id tid;
    shard_id master_shard_id;
    dht::token_range range;
    repair_neighbors neighbors;
    locator::tablet_replica_set replicas;
    locator::effective_replication_map_ptr erm;
};

// Repair mode tombstone GC lets compaction drop tombstones older than the
// last repair of a range, on the ground that the repair made all replicas
// agree on the data written before its time. Writes still waiting in hints
// or batchlog at that time are not covered by that, so they are flushed on
// all nodes before the repair starts.
bool repair_needs_hints_batchlog_flush(const schema& s);

struct tablet_repair_sched_info {
    bool sched_by_scheduler = false;
    bool for_tablet_rebuild = false;
    locator::tablet_repair_incremental_mode incremental_mode;
};

namespace repair {
class task_manager_module;
}

// The state of a single shard repair that the row level repair machinery
// works with.
class shard_repair_state {
public:
    repair_service& rs;
    seastar::sharded<replica::database>& db;
    seastar::sharded<netw::messaging_service>& messaging;
    gms::gossiper& gossiper;
private:
    locator::effective_replication_map_ptr _erm;
    std::string _keyspace;
    streaming::stream_reason _reason;
    // The abort source of the task owning this repair. Plugged in with
    // plug_abort_source() when the task starts.
    seastar::abort_source* _as = nullptr;
public:
    dht::token_range_vector ranges;
    std::vector<table_id> table_ids;
    std::vector<sstring> cfs;
    repair_uniq_id global_repair_id;
    std::vector<sstring> data_centers;
    std::vector<sstring> hosts;
    std::unordered_set<locator::host_id> ignore_nodes;
    std::unordered_map<dht::token_range, repair_neighbors> neighbors;
    repair_stats stats;
    uint64_t nr_ranges_finished = 0;
    size_t nr_failed_ranges = 0;
    int ranges_index = 0;
    std::unordered_set<sstring> dropped_tables;
    std::unordered_set<locator::host_id> nodes_down;
    bool hints_batchlog_flushed = false;
    bool small_table_optimization = false;
    size_t small_table_optimization_ranges_reduced_factor = 1;
private:
    bool _aborted = false;
    service::frozen_topology_guard _frozen_topology_guard;
    service::topology_guard _topology_guard = {service::null_topology_guard};
    std::optional<semaphore> _user_ranges_parallelism;
    uint64_t _ranges_complete = 0;
public:
    tablet_repair_sched_info sched_info;
public:
    shard_repair_state(repair_service& repair,
            sstring keyspace,
            locator::effective_replication_map_ptr erm_,
            dht::token_range_vector ranges_,
            std::vector<table_id> table_ids_,
            repair_uniq_id global_repair_id_,
            std::vector<sstring> data_centers_,
            std::vector<sstring> hosts_,
            std::unordered_set<locator::host_id> ignore_nodes_,
            std::unordered_map<dht::token_range, repair_neighbors> neighbors_,
            streaming::stream_reason reason_,
            bool hints_batchlog_flushed,
            bool small_table_optimization,
            std::optional<int> ranges_parallelism,
            service::frozen_topology_guard topo_guard,
            tablet_repair_sched_info sched_info_ = tablet_repair_sched_info(),
            size_t small_table_optimization_ranges_reduced_factor_ = 1);

    void plug_abort_source(seastar::abort_source& as) noexcept {
        _as = &as;
    }

    void check_in_abort_or_shutdown();
    // Logs the repair outcome and throws if the repair failed. failed_because
    // carries the error that interrupted the repair loop, if any.
    void check_failed_ranges(const std::optional<sstring>& failed_because);
    repair_neighbors get_repair_neighbors(const dht::token_range& range);
    size_t ranges_size() const noexcept;
    // Returns the token metadata version pinned by this repair's
    // effective_replication_map, or nullopt if it does not hold one.
    std::optional<locator::token_metadata::version_t> pinned_token_metadata_version() const noexcept {
        return _erm ? std::optional(_erm->get_token_metadata().get_version()) : std::nullopt;
    }
    void abort() noexcept;
    void update_statistics(const repair_stats& o) {
        stats.add(o);
    }
    const std::vector<sstring>& table_names() const {
        return cfs;
    }
    const std::string& get_keyspace() const noexcept {
        return _keyspace;
    }
    streaming::stream_reason reason() const noexcept {
        return _reason;
    }
    service::frozen_topology_guard get_frozen_topology_guard() const noexcept {
        return _frozen_topology_guard;
    }
    locator::effective_replication_map_ptr get_erm();

    friend class repair_service;
    friend class repair::task_manager_module;
};

namespace std {

template<>
struct hash<repair_hash> {
    size_t operator()(repair_hash h) const { return h.hash; }
};

template<>
struct hash<node_repair_meta_id> {
    size_t operator()(node_repair_meta_id id) const { return utils::tuple_hash()(id.ip, id.repair_meta_id); }
};

}

template <> struct fmt::formatter<row_level_diff_detect_algorithm> : fmt::formatter<string_view> {
    auto format(row_level_diff_detect_algorithm algo, fmt::format_context& ctx) const {
        return formatter<string_view>::format(format_as(algo), ctx);
    }
};
