/*
 * Copyright (C) 2015-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "repair.hh"
#include "gms/gossip_address_map.hh"
#include "node_ops/node_ops_ctl.hh"
#include "locator/abstract_replication_strategy.hh"
#include "repair/row_level.hh"

#include "locator/network_topology_strategy.hh"
#include "streaming/stream_reason.hh"
#include "gms/inet_address.hh"
#include "gms/gossiper.hh"
#include "gms/feature_service.hh"
#include "message/messaging_service.hh"
#include "streaming/table_check.hh"
#include "replica/database.hh"
#include "service/migration_manager.hh"
#include "service/storage_service.hh"
#include "sstables/sstables.hh"
#include "partition_range_compat.hh"
#include "db/cluster_config_manager.hh"
#include "db/cluster_config_registry.hh"
#include "utils/assert.hh"
#include "utils/chain_abort_source.hh"
#include "utils/error_injection.hh"
#include "utils/from_chars_exactly.hh"

#include <boost/algorithm/string/predicate.hpp>
#include <boost/algorithm/string/split.hpp>
#include <boost/algorithm/string/classification.hpp>
#include <boost/range/algorithm_ext.hpp>

#include <fmt/ranges.h>

#include <limits>

#include <seastar/core/gate.hh>
#include <seastar/util/defer.hh>
#include <seastar/core/metrics_registration.hh>
#include <seastar/core/abort_on_expiry.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/sleep.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/coroutine/exception.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/coroutine/parallel_for_each.hh>

#include <exception>
#include <cfloat>
#include <atomic>
#include <utility>

#include "idl/repair.dist.hh"
#include "idl/node_ops.dist.hh"
#include "utils/user_provided_param.hh"
#include "utils/labels.hh"

using namespace std::chrono_literals;

logging::logger rlogger("repair");

node_ops_info::node_ops_info(node_ops_id ops_uuid_, shared_ptr<abort_source> as_, std::list<locator::host_id>&& ignore_nodes_) noexcept
    : ops_uuid(ops_uuid_)
    , as(std::move(as_))
    , ignore_nodes(std::move(ignore_nodes_))
{}

void node_ops_info::check_abort() {
    if (as && as->abort_requested()) {
        auto msg = format("Node operation with ops_uuid={} is aborted", ops_uuid);
        rlogger.warn("{}", msg);
        throw std::runtime_error(msg);
    }
}

node_ops_metrics::node_ops_metrics(shared_ptr<repair::task_manager_module> module)
    : _module(module)
{
    namespace sm = seastar::metrics;
    auto ops_label_type = sm::label("ops");
    _metrics.add_group("node_ops", {
        sm::make_gauge("finished_percentage", [this] { return bootstrap_finished_percentage(); },
                sm::description("Finished percentage of node operation on this shard"), {ops_label_type("bootstrap"), basic_level}),
        sm::make_gauge("finished_percentage", [this] { return replace_finished_percentage(); },
                sm::description("Finished percentage of node operation on this shard"), {ops_label_type("replace"), basic_level}),
        sm::make_gauge("finished_percentage", [this] { return rebuild_finished_percentage(); },
                sm::description("Finished percentage of node operation on this shard"), {ops_label_type("rebuild"), basic_level}),
        sm::make_gauge("finished_percentage", [this] { return decommission_finished_percentage(); },
                sm::description("Finished percentage of node operation on this shard"), {ops_label_type("decommission"), basic_level}),
        sm::make_gauge("finished_percentage", [this] { return removenode_finished_percentage(); },
                sm::description("Finished percentage of node operation on this shard"), {ops_label_type("removenode"), basic_level}),
        sm::make_gauge("finished_percentage", [this] { return repair_finished_percentage(); },
                sm::description("Finished percentage of node operation on this shard"), {ops_label_type("repair"), basic_level}),
    });
}

float node_ops_metrics::bootstrap_finished_percentage() {
    return bootstrap_total_ranges == 0 ? 1 : float(bootstrap_finished_ranges) / float(bootstrap_total_ranges);
}
float node_ops_metrics::replace_finished_percentage() {
    return replace_total_ranges == 0 ? 1 : float(replace_finished_ranges) / float(replace_total_ranges);
}
float node_ops_metrics::rebuild_finished_percentage() {
    return rebuild_total_ranges == 0 ? 1 : float(rebuild_finished_ranges) / float(rebuild_total_ranges);
}
float node_ops_metrics::decommission_finished_percentage() {
    return decommission_total_ranges == 0 ? 1 : float(decommission_finished_ranges) / float(decommission_total_ranges);
}
float node_ops_metrics::removenode_finished_percentage() {
    return removenode_total_ranges == 0 ? 1 : float(removenode_finished_ranges) / float(removenode_total_ranges);
}

std::string_view format_as(row_level_diff_detect_algorithm algo) {
    using enum row_level_diff_detect_algorithm;
    switch (algo) {
    case send_full_set:
        return "send_full_set";
    case send_full_set_rpc_stream:
        return "send_full_set_rpc_stream";
    };
    return "unknown";
}

// Whether the node operation is one for which the small table optimization is
// supported. It only makes sense for operations that sync the whole ring
// (bootstrap, rebuild, decommission). User tables are only size-probed for these.
static bool small_table_optimization_reason_supported(streaming::stream_reason reason) {
    return reason == streaming::stream_reason::bootstrap ||
           reason == streaming::stream_reason::rebuild ||
           reason == streaming::stream_reason::decommission;
}

bool should_enable_small_table_optimization_for_rbno(bool enable_small_table_optimization_for_rbno, sstring keyspace, streaming::stream_reason reason) {
    bool small_table_optimization = false;
    if (enable_small_table_optimization_for_rbno) {
        static const std::unordered_set<sstring> small_table_optimization_enabled_ks = {
            "system_distributed",
            "system_distributed_everywhere",
            "system_replicated_keys",
            "system_auth",
            "system_traces"
        };
        if (small_table_optimization_reason_supported(reason)) {
            small_table_optimization = small_table_optimization_enabled_ks.contains(keyspace);
        }
    }
    return small_table_optimization;
}

// Probe the on-disk size of a user table on the local node and on the given
// neighbor nodes (the replicas the node operation syncs from), and return the
// largest size reported by any of them. This is used to decide whether a user
// table is small enough for the small table optimization: for the join style
// operations (bootstrap, replace, rebuild) the local node is still (mostly)
// empty, so the size has to be read from the source replicas; for decommission
// the data is still local.
static future<uint64_t> get_max_table_on_disk_size(repair_service& rs, repair_uniq_id id,
        const sstring& keyspace, const sstring& cf, table_id table,
        const std::vector<locator::host_id>& nodes) {
    uint64_t max_size = co_await local_table_on_disk_size(rs.get_db(), table);
    co_await coroutine::parallel_for_each(nodes, [&] (locator::host_id node) -> future<> {
        try {
            auto size = co_await ser::repair_rpc_verbs::send_repair_get_table_size(&rs.get_messaging(), node, table);
            max_size = std::max(max_size, size);
        } catch (...) {
            // If a replica cannot report the size (e.g. an old node without the
            // verb, or a transient error), be conservative and treat the table as
            // too big for the optimization.
            rlogger.warn("repair[{}]: Failed to get table size for {}.{} from node={}: {}. Treating table as not small.",
                    id.uuid(), keyspace, cf, node, std::current_exception());
            max_size = std::numeric_limits<uint64_t>::max();
        }
    });
    co_return max_size;
}

// Partition the tables of a keyspace into those that should use the small table
// optimization (small_cfs) and the rest (normal_cfs). All tables of the small
// system keyspaces are always optimized; user tables are optimized only when
// their on-disk size (probed on the replicas we sync from) is small enough.
static future<std::pair<std::vector<sstring>, std::vector<sstring>>>
partition_tables_for_small_table_optimization(repair_service& rs, replica::database& db, repair_uniq_id id,
        const sstring& keyspace, std::vector<sstring> cfs, streaming::stream_reason reason,
        const std::vector<locator::host_id>& neighbor_nodes) {
    bool enable_small_table_optimization = rs.get_config().enable_small_table_optimization_for_rbno();
    uint64_t max_table_size = rs.get_config().small_table_optimization_for_rbno_max_table_size();
    // The size based auto-detection probes table sizes on the sync neighbors via
    // the repair_get_table_size RPC verb, so it is only used when the whole
    // cluster supports it. Until then, user tables fall back to the regular
    // ranged repair (the always optimized small system keyspaces are unaffected).
    bool size_probe_supported = db.features().small_table_optimization_size_probe;

    // Whether the small table optimization applies to the whole keyspace
    // regardless of size (the always optimized small system keyspaces). This is
    // a keyspace level decision, so compute it once.
    bool keyspace_always_small = should_enable_small_table_optimization_for_rbno(enable_small_table_optimization, keyspace, reason);
    // Whether user tables of this keyspace should be auto-detected by their
    // on-disk size. Only done for the supported reasons and when the whole
    // cluster supports the size probe RPC verb.
    bool auto_detect_by_size = !keyspace_always_small && enable_small_table_optimization &&
            size_probe_supported && small_table_optimization_reason_supported(reason);

    std::vector<sstring> small_cfs;
    std::vector<sstring> normal_cfs;
    if (!auto_detect_by_size) {
        // Either an always optimized system keyspace (all tables small) or the
        // size based auto-detection does not apply (all tables normal).
        (keyspace_always_small ? small_cfs : normal_cfs) = std::move(cfs);
        co_return std::make_pair(std::move(small_cfs), std::move(normal_cfs));
    }

    // Probe the size of all user tables in parallel and classify each table as
    // small or normal based on its max on-disk size across the replicas we sync
    // from. The classification and the push into the result vectors run
    // synchronously (no preemption point between them), so pushing directly from
    // the parallel loop is safe.
    co_await coroutine::parallel_for_each(cfs, [&] (sstring& cf) -> future<> {
        table_id table;
        try {
            table = db.find_uuid(keyspace, cf);
        } catch (replica::no_such_column_family&) {
            co_return;
        }
        uint64_t size = co_await get_max_table_on_disk_size(rs, id, keyspace, cf, table, neighbor_nodes);
        bool small = size <= max_table_size;
        rlogger.info("repair[{}]: small table optimization size check keyspace={}, table={}, size={}, max_table_size={}, small_table_optimization={}",
                id.uuid(), keyspace, cf, size, max_table_size, small);
        (small ? small_cfs : normal_cfs).push_back(std::move(cf));
    });
    co_return std::make_pair(std::move(small_cfs), std::move(normal_cfs));
}

static size_t get_nr_tables(const replica::database& db, const sstring& keyspace) {
    size_t tables = 0;
    db.get_tables_metadata().for_each_table_id([&keyspace, &tables] (const std::pair<sstring, sstring>& kscf, table_id) {
        tables += kscf.first == keyspace;
    });
    return tables;
}

static std::vector<sstring> list_column_families(const replica::database& db, const sstring& keyspace) {
    std::vector<sstring> ret;
    db.get_tables_metadata().for_each_table_id([&] (const std::pair<sstring, sstring>& kscf, table_id) {
        if (kscf.first == keyspace) {
            ret.push_back(kscf.second);
        }
    });
    return ret;
}

static const replica::column_family* find_column_family_if_exists(const replica::database& db, std::string_view ks_name, std::string_view cf_name, bool warn = true) {
    try {
        auto uuid = db.find_uuid(std::move(ks_name), std::move(cf_name));
        return &db.find_column_family(uuid);
    } catch (replica::no_such_column_family&) {
        if (warn) {
            rlogger.warn("{:t}", std::current_exception());
        }
        return nullptr;
    }
}

static const replica::column_family* find_column_family_if_exists(const replica::database& db, const table_id& uuid, bool warn = true) {
    try {
        return &db.find_column_family(uuid);
    } catch (...) {
        if (warn) {
            rlogger.warn("{:t}", std::current_exception());
        }
        return nullptr;
    }
}

std::ostream& operator<<(std::ostream& os, const repair_uniq_id& x) {
    return os << format("[id={}, uuid={}]", x.id, x.uuid());
}

// Must run inside a seastar thread
static std::vector<table_id> get_table_ids(const replica::database& db, const sstring& keyspace, const std::vector<sstring>& tables) {
    std::vector<table_id> table_ids;
    table_ids.reserve(tables.size());
    for (auto& table : tables) {
        thread::maybe_yield();
        try {
            table_ids.push_back(db.find_uuid(keyspace, table));
        } catch (replica::no_such_column_family&) {
            rlogger.warn("Column family {} does not exist in keyspace {}", table, keyspace);
        }
    }
    return table_ids;
}

static std::vector<sstring> get_table_names(const replica::database& db, const std::vector<table_id>& table_ids) {
    std::vector<sstring> table_names;
    table_names.reserve(table_ids.size());
    for (auto& table_id : table_ids) {
        auto* cf = find_column_family_if_exists(db, table_id);
        table_names.push_back(cf ? cf->schema()->cf_name() : "");
    }
    return table_names;
}

template<typename Collection, typename T>
void remove_item(Collection& c, T& item) {
    auto it = std::find(c.begin(), c.end(), item);
    if (it != c.end()) {
        c.erase(it);
    }
}

repair_neighbors::repair_neighbors(std::vector<locator::host_id> nodes, std::vector<shard_id> shards)
    : all(std::move(nodes))
{
    if (all.size() != shards.size()) {
        throw std::runtime_error("The number of shards and nodes do not match");
    }
    for (unsigned i = 0; i < all.size(); i++) {
        shard_map[all[i]] = shards[i];
    }
}

// Return all of the neighbors with whom we share the provided range.
static std::vector<locator::host_id> get_neighbors(
        const gms::gossiper& gossiper,
        const locator::effective_replication_map& erm,
        const sstring& ksname, query::range<dht::token> range,
        const std::vector<sstring>& data_centers,
        const std::vector<sstring>& hosts,
        const std::unordered_set<locator::host_id>& ignore_nodes, bool small_table_optimization = false) {
    dht::token tok = range.end() ? range.end()->value() : dht::maximum_token();
    auto ret = erm.get_natural_replicas(tok);
    if (small_table_optimization) {
        auto token_owners = erm.get_token_metadata().get_normal_token_owners();
        ret = host_id_vector_replica_set(token_owners.begin(), token_owners.end());
    }
    auto my_address = erm.get_topology().my_host_id();
    remove_item(ret, my_address);

    if (!data_centers.empty()) {
        auto dc_endpoints_map = erm.get_token_metadata().get_datacenter_token_owners();
        std::unordered_set<locator::host_id> dc_endpoints;
        for (const sstring& dc : data_centers) {
            auto it = dc_endpoints_map.find(dc);
            if (it == dc_endpoints_map.end()) {
                std::vector<sstring> dcs;
                for (const auto& e : dc_endpoints_map) {
                    dcs.push_back(e.first);
                }
                throw std::runtime_error(fmt::format("Unknown data center '{}'. "
                        "Known data centers: {}", dc, dcs));
            }
            for (const auto& endpoint : it->second) {
                dc_endpoints.insert(endpoint);
            }
        }
        // We require, like Cassandra does, that the current host must also
        // be part of the repair
        if (!dc_endpoints.contains(my_address)) {
            throw std::runtime_error("The current host must be part of the repair");
        }
        // The resulting list of nodes is the intersection of the nodes in the
        // listed data centers, and the (range-dependent) list of neighbors.
        std::unordered_set<locator::host_id> neighbor_set(ret.begin(), ret.end());
        ret.clear();
        for (const auto& endpoint : dc_endpoints) {
            if (neighbor_set.contains(endpoint)) {
                ret.push_back(endpoint);
            }
        }
    } else if (!hosts.empty()) {
        bool found_me = false;
        std::unordered_set<locator::host_id> neighbor_set(ret.begin(), ret.end());
        ret.clear();
        for (const sstring& host : hosts) {
            gms::inet_address ip;
            try {
                ip = gms::inet_address(host);
            } catch(...) {
                throw std::runtime_error(format("Unknown host specified: {}", host));
            }

            try {
                auto endpoint = gossiper.get_host_id(ip);

                if (endpoint == my_address) {
                    found_me = true;
                } else if (neighbor_set.contains(endpoint)) {
                    ret.push_back(endpoint);
                    // If same host is listed twice, don't add it again later
                    neighbor_set.erase(endpoint);
                }
            } catch (...) {
                    rlogger.warn("Provided host ip {} has no corresponding host id", ip);
            }
            // Nodes which aren't neighbors for this range are ignored.
            // This allows the user to give a list of "good" nodes, where
            // for each different range, only the subset of nodes actually
            // holding a replica of the given range is used. This,
            // however, means the user is never warned if one of the nodes
            // on the list isn't even part of the cluster.
        }
        // We require, like Cassandra does, that the current host must also
        // be listed on the "-hosts" option - even those we don't want it in
        // the returned list:
        if (!found_me) {
            throw std::runtime_error("The current host must be part of the repair");
        }
        if (ret.size() < 1) {
            auto me = my_address;
            auto others = erm.get_natural_replicas(tok);
            remove_item(others, me);
            throw std::runtime_error(fmt::format("Repair requires at least two "
                    "endpoints that are neighbors before it can continue, "
                    "the endpoint used for this repair is {}, other "
                    "available neighbors are {} but these neighbors were not "
                    "part of the supplied list of hosts to use during the "
                    "repair ({}).", me, others, hosts));
        }
    } else if (!ignore_nodes.empty()) {
        auto it = std::remove_if(ret.begin(), ret.end(), [&ignore_nodes] (const locator::host_id& node) {
            return ignore_nodes.contains(node);
        });
        ret.erase(it, ret.end());
    }

    return std::move(ret) | std::ranges::to<std::vector<locator::host_id>>();
}

static future<std::list<locator::host_id>> get_hosts_participating_in_repair(
        const gms::gossiper& gossiper,
        const locator::effective_replication_map& erm,
        const sstring& ksname,
        const dht::token_range_vector& ranges,
        const std::vector<sstring>& data_centers,
        const std::vector<sstring>& hosts,
        const std::unordered_set<locator::host_id>& ignore_nodes) {

    std::unordered_set<locator::host_id> participating_hosts;

    // Repair coordinator must participate in repair, but it is never
    // returned by get_neighbors - add it here
    auto my_address = erm.get_topology().my_host_id();
    participating_hosts.insert(my_address);

    co_await do_for_each(ranges, [&] (const dht::token_range& range) {
        const auto nbs = get_neighbors(gossiper, erm, ksname, range, data_centers, hosts, ignore_nodes);
        for (const auto& nb : nbs) {
            participating_hosts.insert(nb);
        }
    });

    co_return std::list<locator::host_id>(participating_hosts.begin(), participating_hosts.end());
}


future<gc_clock::time_point> flush_hints_batchlog_on_node(netw::messaging_service& ms, locator::host_id node, const repair_flush_hints_batchlog_request& req, abort_source& as) {
    auto start_time = gc_clock::now();
    std::chrono::milliseconds margin = std::chrono::seconds(30);
    if (auto injected = utils::get_local_injector().inject_parameter<uint32_t>("repair_flush_hints_batchlog_rpc_margin_in_ms")) {
        margin = std::chrono::milliseconds(*injected);
    }
    abort_on_expiry expiry(lowres_clock::now() + std::max(req.hints_timeout, req.batchlog_timeout) + margin);
    auto sub = utils::chain_abort_source(expiry.abort_source(), as);
    repair_flush_hints_batchlog_response resp;
    try {
        resp = co_await ser::repair_rpc_verbs::send_repair_flush_hints_batchlog(&ms, node, expiry.abort_source(), req);
    } catch (const abort_requested_exception&) {
        // The rpc layer reports every abort the same way; the expiry knows why.
        if (auto ep = expiry.abort_source().abort_requested_exception_ptr()) {
            std::rethrow_exception(std::move(ep));
        }
        throw;
    }
    // A node too old to report its flush time returns epoch. The time the
    // flush was asked for is earlier than the flush, so it is safe to use.
    if (resp.flush_time == gc_clock::time_point()) {
        rlogger.debug("Got empty flush_time from node={}. Please upgrade the node.", node);
        co_return start_time;
    }
    co_return resp.flush_time;
}

bool repair_needs_hints_batchlog_flush(const schema& s) {
    return s.tombstone_gc_options().mode() == tombstone_gc_mode::repair;
}

std::chrono::seconds repair_hints_batchlog_flush_timeout(const db::cluster_config_manager& ccm) {
    const auto* option = db::cluster_config_registry::find(db::cluster_config_registry::option_name::repair_hints_batchlog_flush_timeout_in_seconds);
    if (!option) {
        on_internal_error(rlogger, "repair_hints_batchlog_flush_timeout_in_seconds is not a registered cluster config option");
    }
    return std::chrono::seconds(ccm.resolve_integer_config(*option, {}));
}

future<repair_service::flush_hints_result> repair_service::flush_hints(repair_uniq_id id,
        sstring keyspace, std::vector<sstring> cfs,
        std::unordered_set<locator::host_id> ignore_nodes, abort_source& as, bool force) {
    auto& db = get_db().local();
    auto uuid = id.uuid();
    flush_hints_result res;
    if (db.features().tombstone_gc_options) {
        for (auto& table: cfs) {
            if (const auto* cf = find_column_family_if_exists(db, keyspace, table)) {
                res.needed |= repair_needs_hints_batchlog_flush(*cf->schema());
            }
        }
    }

    if (res.needed || force) {
        auto waiting_nodes = db.get_token_metadata().get_topology().get_all_host_ids();
        std::erase_if(waiting_nodes, [&] (const auto& addr) {
            return ignore_nodes.contains(addr);
        });
        auto timeout = repair_hints_batchlog_flush_timeout(_cluster_config.local());
        repair_flush_hints_batchlog_request req{id.uuid(), {}, timeout, timeout};
        auto start_time = gc_clock::now();
        std::vector<gc_clock::time_point> times;
        try {
            std::vector<locator::host_id> nodes_down;
            for (auto& node : waiting_nodes) {
                co_await coroutine::maybe_yield();
                if (!get_gossiper().is_alive(node)) {
                    nodes_down.push_back(node);
                }
            }
            if (!nodes_down.empty()) {
                rlogger.warn("repair[{}]: Skipped sending repair_flush_hints_batchlog due to nodes_down={}, continue to run repair",
                        uuid, nodes_down);
                co_return res;
            }
            co_await parallel_for_each(waiting_nodes, [this, uuid, &times, &req, &as] (locator::host_id node) -> future<> {
                rlogger.debug("repair[{}]: Sending repair_flush_hints_batchlog to node={}, started",
                        uuid, node);
                try {
                    auto& ms = get_messaging();
                    times.push_back(co_await flush_hints_batchlog_on_node(ms, node, req, as));
                } catch (const abort_requested_exception&) {
                    throw;
                } catch (...) {
                    rlogger.warn("repair[{}]: Sending repair_flush_hints_batchlog to node={}, failed: {}",
                            uuid, node, std::current_exception());
                    throw;
                }
            });
            if (!times.empty()) {
                auto it = std::min_element(times.begin(), times.end());
                res.flush_time = *it;
            }
            // An ignored node may hold hints or batchlog entries for the repaired
            // ranges, as a coordinator, even if it is not a replica of them. They
            // were not flushed, like those of a down node, so the flush is not
            // complete: recording the repair time would let tombstone GC purge
            // tombstones which may still shadow those writes, resurrecting them
            // when they are replayed. The live nodes are still flushed, as the
            // flush also sends (or discards) the hints they hold.
            res.flushed = ignore_nodes.empty();
            auto duration = std::chrono::duration<float>(gc_clock::now() - start_time);
            rlogger.debug("repair[{}]: Finished repair_flush_hints_batchlog flush_times={} flush_time={} flush_duration={} flushed={}",
                    uuid, times, res.flush_time, duration, res.flushed);
        } catch (...) {
            as.check();
            rlogger.warn("repair[{}]: Sending repair_flush_hints_batchlog failed, continue to run repair", uuid);
        }
    } else {
        rlogger.debug("repair[{}]: Skipped sending repair_flush_hints_batchlog", uuid);
    }
    co_return res;
}


float node_ops_metrics::repair_finished_percentage() {
    return _module->report_progress();
}

repair::task_manager_module::task_manager_module(tasks::task_manager& tm, repair_service& rs, size_t max_repair_memory) noexcept
    : tasks::task_manager::module(tm, "repair")
    , _rs(rs)
    , _range_parallelism_semaphore(std::max(size_t(1), size_t(max_repair_memory / max_repair_memory_per_range / 4)),
            named_semaphore_exception_factory{"repair range parallelism"})
{
    auto nr = _range_parallelism_semaphore.available_units();
    rlogger.info("Setting max_repair_memory={}, max_repair_memory_per_range={}, max_repair_ranges_in_parallel={}",
        max_repair_memory, max_repair_memory_per_range, nr);
}

void repair::task_manager_module::start(repair_uniq_id id) {
    _pending_repairs.insert(id.uuid());
    _status[id.id] = repair_status::RUNNING;
}

void repair::task_manager_module::done(repair_uniq_id id, bool succeeded) {
    _pending_repairs.erase(id.uuid());
    if (succeeded) {
        _status.erase(id.id);
    } else {
        _status[id.id] = repair_status::FAILED;
    }
    _done_cond.broadcast();
}

repair_uniq_id repair::task_manager_module::get_repair_uniq_id(tasks::task_manager::task::impl& task) const noexcept {
    return repair_uniq_id{
        .id = task.get_status().sequence_number,
        .task_id = task.get_status().id,
    };
}

repair_status repair::task_manager_module::get(int id) const {
    if (std::cmp_greater(id, _sequence_number)) {
        throw std::runtime_error(format("unknown repair id {}", id));
    }
    auto it = _status.find(id);
    if (it == _status.end()) {
        return repair_status::SUCCESSFUL;
    } else {
        return it->second;
    }
}

future<repair_status> repair::task_manager_module::repair_await_completion(int id, std::chrono::steady_clock::time_point timeout) {
    return seastar::with_gate(async_gate(), [this, id, timeout] {
        if (std::cmp_greater(id, _sequence_number)) {
            return make_exception_future<repair_status>(std::runtime_error(format("unknown repair id {}", id)));
        }
        return repeat_until_value([this, id, timeout] {
            auto it = _status.find(id);
            if (it == _status.end()) {
                return make_ready_future<std::optional<repair_status>>(repair_status::SUCCESSFUL);
            } else {
                if (it->second == repair_status::FAILED) {
                    return make_ready_future<std::optional<repair_status>>(repair_status::FAILED);
                } else {
                    return _done_cond.wait(timeout).then([] {
                        return make_ready_future<std::optional<repair_status>>(std::nullopt);
                    }).handle_exception_type([] (condition_variable_timed_out&) {
                        return make_ready_future<std::optional<repair_status>>(repair_status::RUNNING);
                    });
                }
            }
        });
    });
}

void repair::task_manager_module::check_in_shutdown() {
    abort_source().check();
}

void repair::task_manager_module::add_shard_repair_state(int id, lw_shared_ptr<shard_repair_state> rstate) {
    _repairs.emplace(id, std::move(rstate));
}

void repair::task_manager_module::remove_shard_repair_state(int id) {
    _repairs.erase(id);
}

std::vector<int> repair::task_manager_module::get_active() const {
    return _status | std::views::filter([] (auto& x) {
        return x.second == repair_status::RUNNING;
    }) | std::views::keys | std::ranges::to<std::vector>();
}

size_t repair::task_manager_module::nr_running_repair_jobs() {
    size_t count = 0;
    if (this_shard_id() != 0) {
        return count;
    }
    for (auto& x : _status) {
        auto& status = x.second;
        if (status == repair_status::RUNNING) {
            count++;
        }
    }
    return count;
}

future<bool> repair::task_manager_module::is_aborted(const tasks::task_id& uuid, shard_id shard) {
    return get_task_manager().container().invoke_on(shard, [name = get_name(), uuid] (tasks::task_manager& tm) {
        auto module = tm.find_module(name);
        auto it = module->get_local_tasks().find(uuid);
        return it != module->get_local_tasks().end() && it->second->abort_requested();
    });
}

void repair::task_manager_module::abort_all_repairs() {
    for (auto& id : _pending_repairs) {
        auto it = get_local_tasks().find(id);
        if (it != get_local_tasks().end()) {
            // If the task is aborted, its state will change to failed. One can wait for this with task_manager::task::done().
            it->second->abort();
        }
    }
    rlogger.info0("Started to abort repair jobs={}, nr_jobs={}", _pending_repairs, _pending_repairs.size());
}

void repair::task_manager_module::abort_repairs_pinning_stale_versions(locator::token_metadata::version_t current_version) {
    for (auto& [id, rstate] : _repairs) {
        if (rstate->reason() != streaming::stream_reason::repair) {
            continue;
        }
        auto pinned_version = rstate->pinned_token_metadata_version();
        if (pinned_version && *pinned_version < current_version) {
            rlogger.warn("repair[{}]: Aborting repair job because it pins stale token metadata version {} which blocks a topology barrier for version {}, keyspace={}, tables={}",
                    rstate->global_repair_id.uuid(), *pinned_version, current_version, rstate->get_keyspace(), rstate->table_names());
            rstate->abort();
        }
    }
}

float repair::task_manager_module::report_progress() {
    uint64_t nr_ranges_finished = 0;
    uint64_t nr_ranges_total = 0;
    for (auto& [id, rstate] : _repairs) {
        if (rstate->reason() == streaming::stream_reason::repair) {
            nr_ranges_total += rstate->ranges_size();
            nr_ranges_finished += rstate->nr_ranges_finished;
        }
    }
    return nr_ranges_total == 0 ? 1 : float(nr_ranges_finished) / float(nr_ranges_total);
}

named_semaphore& repair::task_manager_module::range_parallelism_semaphore() {
    return _range_parallelism_semaphore;
}

future<> repair::task_manager_module::run(repair_uniq_id id, std::function<void ()> func) {
    return seastar::with_gate(_running_repairs, [this, id, func = std::move(func)] () mutable {
        start(id);
        return seastar::async([func = std::move(func)] { func(); }).then([this, id] {
            rlogger.info("repair[{}]: completed successfully", id.uuid());
            done(id, true);
        }).handle_exception([this, id] (std::exception_ptr ep) {
            done(id, false);
            return make_exception_future(std::move(ep));
        });
    });
}

future<> repair::task_manager_module::abort_and_wait_for_running_repairs() {
    if (_running_repairs.is_closed()) {
        return make_ready_future<>();
    }
    rlogger.info0("Aborting running repairs and waiting for them to finish");
    abort_source().request_abort();
    return _running_repairs.close();
}

future<uint64_t> estimate_partitions(seastar::sharded<replica::database>& db, const sstring& keyspace,
        const sstring& cf, const dht::token_range& range) {
    return db.map_reduce0(
        [keyspace, cf, range] (auto& db) {
            // FIXME: column_family should have a method to estimate the number of
            // partitions (and of course it should use cardinality estimation bitmaps,
            // not trivial sum). We shouldn't have this ugly code here...
            // FIXME: If sstables are shared, they will be accounted more than
            // once. However, shared sstables should exist for a short-time only.
            auto& table = db.find_column_family(keyspace, cf);
            return table.estimated_partitions_in_range(range);
        },
        uint64_t(0),
        std::plus<uint64_t>()
    );
}

future<uint64_t> local_table_on_disk_size(seastar::sharded<replica::database>& db, table_id table) {
    return db.map_reduce0(
        [table] (const replica::database& db) -> uint64_t {
            const auto* cf = find_column_family_if_exists(db, table, false);
            return cf ? uint64_t(cf->live_disk_space_used().on_disk) : uint64_t(0);
        },
        uint64_t(0),
        std::plus<uint64_t>()
    );
}

// Repairs a list of token ranges, each assumed to be a token
// range for which this node holds a replica, and, importantly, each range
// is assumed to be a indivisible in the sense that all the tokens in has the
// same nodes as replicas.
future<tasks::task_manager::task_ptr> repair::task_manager_module::start_shard_repair_task(tasks::task_info parent_data, lw_shared_ptr<shard_repair_state> rstate, gc_clock::time_point flush_time) {
    tasks::task_manager::task_builder task_builder{shared_from_this(), format("{}", rstate->reason())};
    task_builder.set_scope("shard")
                .set_keyspace(rstate->get_keyspace())
                .set_progress_units("ranges")
                .set_parent_info(parent_data)
                .set_progress_fn([rstate] (const tasks::task_manager::task::impl&) {
                    return make_ready_future<tasks::task_manager::task::progress>(tasks::task_manager::task::progress{
                        .completed = rstate->_ranges_complete,
                        .total = rstate->ranges_size()
                    });
                });
    co_return co_await std::move(task_builder).build([this, rstate, flush_time] (tasks::task_manager::task::impl& self) -> future<> {
        rstate->plug_abort_source(self.get_abort_source());
        rstate->_topology_guard = {rstate->_frozen_topology_guard};
        add_shard_repair_state(rstate->global_repair_id.id, rstate);
        auto cleanup = defer([this, id = rstate->global_repair_id.id] noexcept {
            remove_shard_repair_state(id);
        });
        std::optional<sstring> failed_because;
        try {
            co_await _rs.do_repair_ranges(*rstate, flush_time);
        } catch (...) {
            failed_because.emplace(fmt::to_string(seastar::formattable(std::current_exception())));
            rlogger.debug("repair[{}]: got error in do_repair_ranges: {}",
                rstate->global_repair_id.uuid(), seastar::formattable(std::current_exception()));
        }
        rstate->check_failed_ranges(failed_because);
    });
}

shard_repair_state::shard_repair_state(repair_service& repair,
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
        bool needs_flush_before_repair,
        bool hints_batchlog_flushed,
        bool small_table_optimization,
        std::optional<int> ranges_parallelism,
        service::frozen_topology_guard topo_guard,
        tablet_repair_sched_info sched_info_,
        size_t small_table_optimization_ranges_reduced_factor_)
    : rs(repair)
    , db(repair.get_db())
    , messaging(repair.get_messaging().container())
    , gossiper(repair.get_gossiper())
    , _erm(std::move(erm_))
    , _keyspace(std::move(keyspace))
    , _reason(reason_)
    , ranges(std::move(ranges_))
    , table_ids(std::move(table_ids_))
    , cfs(get_table_names(db.local(), table_ids))
    , global_repair_id(global_repair_id_)
    , data_centers(std::move(data_centers_))
    , hosts(std::move(hosts_))
    , ignore_nodes(std::move(ignore_nodes_))
    , neighbors(std::move(neighbors_))
    , needs_flush_before_repair(needs_flush_before_repair)
    , hints_batchlog_flushed(std::move(hints_batchlog_flushed))
    , small_table_optimization(small_table_optimization)
    , small_table_optimization_ranges_reduced_factor(small_table_optimization_ranges_reduced_factor_)
    , _frozen_topology_guard(topo_guard)
    , _user_ranges_parallelism(ranges_parallelism ? std::optional<semaphore>(semaphore(*ranges_parallelism)) : std::nullopt)
    , sched_info(std::move(sched_info_))
{
    rlogger.debug("repair[{}]: Setting user_ranges_parallelism to {}", global_repair_id.uuid(),
            _user_ranges_parallelism ? std::to_string(_user_ranges_parallelism->available_units()) : "unlimited");
}

void shard_repair_state::check_failed_ranges(const std::optional<sstring>& failed_because) {
    rlogger.info("repair[{}]: stats: repair_reason={}, keyspace={}, tables={}, ranges_nr={}, {}",
        global_repair_id.uuid(), _reason, _keyspace, table_names(), ranges.size(), stats.get_stats());
    if (nr_failed_ranges || _aborted || failed_because) {
        sstring failure = "N/A";
        if (!_aborted) {
            failure = failed_because ? *failed_because : "unknown";
        }
        auto msg = seastar::format("repair[{}]: {} out of {} ranges failed, keyspace={}, tables={}, repair_reason={}, nodes_down_during_repair={}, aborted_by_user={}, failed_because={}",
                global_repair_id.uuid(), nr_failed_ranges, ranges_size(), _keyspace, table_names(), _reason, nodes_down, _aborted, failure);
        rlogger.warn("{}", msg);
        throw std::runtime_error(msg);
    } else {
        if (dropped_tables.size()) {
            rlogger.warn("repair[{}]: completed successfully, keyspace={}, ignoring dropped tables={}", global_repair_id.uuid(), _keyspace, dropped_tables);
        } else {
            rlogger.info("repair[{}]: completed successfully, keyspace={}", global_repair_id.uuid(), _keyspace);
        }
    }
}

void shard_repair_state::check_in_abort_or_shutdown() {
    if (!_as) {
        on_internal_error(rlogger, "shard_repair_state::check_in_abort_or_shutdown(): the abort source is not plugged in");
    }
    try {
        _as->check();
        _topology_guard.check();
    } catch (...) {
        if (!_aborted) {
            _aborted = true;
            rlogger.warn("repair[{}]: Repair job aborted by user, job={}, keyspace={}, tables={}",
                global_repair_id.uuid(), global_repair_id.uuid(), _keyspace, table_names());;
        }
        throw;
    }
}

void shard_repair_state::abort() noexcept {
    if (!_as) {
        on_internal_error_noexcept(rlogger, "shard_repair_state::abort(): the abort source is not plugged in");
        return;
    }
    _as->request_abort();
}

repair_neighbors shard_repair_state::get_repair_neighbors(const dht::token_range& range) {
    return neighbors.empty() ?
        repair_neighbors(get_neighbors(gossiper, *get_erm(), _keyspace, range, data_centers, hosts, ignore_nodes, small_table_optimization)) :
        neighbors[range];
}

size_t shard_repair_state::ranges_size() const noexcept {
    return ranges.size() * table_ids.size();
}

locator::effective_replication_map_ptr shard_repair_state::get_erm() {
    if (!_erm && table_ids.size() != 1) {
        on_internal_error(rlogger, "shard_repair_state::_erm must be non-null when the repair spans more than one table.");
    }
    return _erm ? _erm : db.local().find_column_family(table_ids[0]).get_effective_replication_map();
}

future<> repair_service::repair_range(shard_repair_state& rstate, const dht::token_range& range, table_info table, gc_clock::time_point flush_time) {
    rstate.check_in_abort_or_shutdown();
    rstate.ranges_index++;
    repair_neighbors r_neighbors = rstate.get_repair_neighbors(range);
    auto neighbors = std::move(r_neighbors.all);
    auto mandatory_neighbors = std::move(r_neighbors.mandatory);
    auto live_neighbors = neighbors |
                std::views::filter([&rstate] (const locator::host_id& node) { return rstate.gossiper.is_alive(node); }) |
                std::ranges::to<std::vector>();
    for (auto& node : mandatory_neighbors) {
        auto it = std::find(live_neighbors.begin(), live_neighbors.end(), node);
        if (it == live_neighbors.end()) {
            rstate.nr_failed_ranges++;
            rstate.nodes_down.insert(node);
            auto status = format("failed: mandatory neighbor={} is not alive", node);
            rlogger.error("repair[{}]: Repair {} out of {} ranges, keyspace={}, table={}, range={}, peers={}, live_peers={}, status={}",
                    rstate.global_repair_id.uuid(), rstate.ranges_index, rstate.ranges_size(), rstate.get_keyspace(), table.name, range, neighbors, live_neighbors, status);
            // If the task is aborted, its state will change to failed. One can wait for this with task_manager::task::done().
            rstate.abort();
            co_await coroutine::return_exception(std::runtime_error(fmt::format("Repair mandatory neighbor={} is not alive, keyspace={}, mandatory_neighbors={}",
                node, rstate.get_keyspace(), mandatory_neighbors)));
        }
    }
    if (live_neighbors.size() != neighbors.size()) {
        rstate.nr_failed_ranges++;
        std::unordered_set<locator::host_id> live_neighbors_set(live_neighbors.begin(), live_neighbors.end());
        for (auto& node : neighbors) {
            if (!live_neighbors_set.contains(node)) {
                rstate.nodes_down.insert(node);
            }
        }
        auto status = live_neighbors.empty() ? "skipped_no_live_peers" : "partial";
        rlogger.warn("repair[{}]: Repair {} out of {} ranges, keyspace={}, table={}, range={}, peers={}, live_peers={}, status={}",
                rstate.global_repair_id.uuid(), rstate.ranges_index, rstate.ranges_size(), rstate.get_keyspace(), table.name, range, neighbors, live_neighbors, status);
        if (live_neighbors.empty()) {
            co_return;
        }
        neighbors.swap(live_neighbors);
    }
    if ((neighbors.empty() || rstate.small_table_optimization) && co_await repair_single_replica_range(rstate, table.name, table.id, range, neighbors, flush_time)) {
        co_return;
    }
    if (neighbors.empty()) {
        auto status = "skipped_no_followers";
        rlogger.warn("repair[{}]: Repair {} out of {} ranges,  keyspace={}, table={}, range={}, peers={}, live_peers={}, status={}",
                rstate.global_repair_id.uuid(), rstate.ranges_index, rstate.ranges_size(), rstate.get_keyspace(), table.name, range, neighbors, live_neighbors, status);
        co_return;
    }
    rlogger.debug("repair[{}]: Repair {} out of {} ranges, keyspace={}, table={}, range={}, peers={}, live_peers={}",
        rstate.global_repair_id.uuid(), rstate.ranges_index, rstate.ranges_size(), rstate.get_keyspace(), table.name, range, neighbors, live_neighbors);
    co_await _mm.sync_schema(rstate.db.local(), neighbors);

    // Row level repair
    if (rstate.dropped_tables.contains(table.name)) {
        co_return;
    }
    try {
        auto dropped = co_await streaming::with_table_drop_silenced(rstate.db.local(), _mm, table.id, [&] (const table_id& uuid) {
            return repair_cf_range_row_level(rstate, table.name, table.id, range, neighbors, flush_time);
        });
        if (dropped) {
            rstate.dropped_tables.insert(table.name);
        }
    } catch (...) {
        rstate.nr_failed_ranges++;
        throw;
    }
}

void repair_stats::add(const repair_stats& o) {
    round_nr += o.round_nr;
    round_nr_fast_path_already_synced += o.round_nr_fast_path_already_synced;
    round_nr_fast_path_same_combined_hashes += o.round_nr_fast_path_same_combined_hashes;
    round_nr_slow_path += o.round_nr_slow_path;
    rpc_call_nr += o.rpc_call_nr;
    tx_hashes_nr += o.tx_hashes_nr;
    rx_hashes_nr += o.rx_hashes_nr;
    tx_row_nr += o.tx_row_nr;
    rx_row_nr += o.rx_row_nr;
    tx_row_bytes += o.tx_row_bytes;
    rx_row_bytes += o.rx_row_bytes;
    auto add_map = [] (auto& target, auto& src) {
         for (const auto& [k, v] : src) {
             target[k] += v;
         }
    };
    add_map(row_from_disk_bytes, o.row_from_disk_bytes);
    add_map(row_from_disk_nr, o.row_from_disk_nr);
    add_map(tx_row_nr_peer, o.tx_row_nr_peer);
    add_map(rx_row_nr_peer, o.rx_row_nr_peer);
}

sstring repair_stats::get_stats() {
    std::map<locator::host_id, float> row_from_disk_bytes_per_sec;
    std::map<locator::host_id, float> row_from_disk_rows_per_sec;
    auto duration = std::chrono::duration_cast<std::chrono::duration<float>>(lowres_clock::now() - start_time).count();
    for (auto& x : row_from_disk_bytes) {
        if (std::fabs(duration) > FLT_EPSILON) {
            row_from_disk_bytes_per_sec[x.first] = x.second / duration / 1024 / 1024;
        } else {
            row_from_disk_bytes_per_sec[x.first] = 0;
        }
    }
    for (auto& x : row_from_disk_nr) {
        if (std::fabs(duration) > FLT_EPSILON) {
            row_from_disk_rows_per_sec[x.first] = x.second / duration;
        } else {
            row_from_disk_rows_per_sec[x.first] = 0;
        }
    }
    return seastar::format("round_nr={}, round_nr_fast_path_already_synced={}, round_nr_fast_path_same_combined_hashes={}, round_nr_slow_path={}, rpc_call_nr={}, tx_hashes_nr={}, rx_hashes_nr={}, duration={} seconds, tx_row_nr={}, rx_row_nr={}, tx_row_bytes={}, rx_row_bytes={}, row_from_disk_bytes={}, row_from_disk_nr={}, row_from_disk_bytes_per_sec={} MiB/s, row_from_disk_rows_per_sec={} Rows/s, tx_row_nr_peer={}, rx_row_nr_peer={}",
            round_nr,
            round_nr_fast_path_already_synced,
            round_nr_fast_path_same_combined_hashes,
            round_nr_slow_path,
            rpc_call_nr,
            tx_hashes_nr,
            rx_hashes_nr,
            duration,
            tx_row_nr,
            rx_row_nr,
            tx_row_bytes,
            rx_row_bytes,
            row_from_disk_bytes,
            row_from_disk_nr,
            row_from_disk_bytes_per_sec,
            row_from_disk_rows_per_sec,
            tx_row_nr_peer,
            rx_row_nr_peer);
}

struct repair_options {
    // If primary_range is true, we should perform repair only on this node's
    // primary ranges. The default of false means perform repair on all ranges
    // held by the node. primary_range=true is useful if the user plans to
    // repair all nodes.
    bool primary_range = false;
    // If ranges is not empty, it overrides the repair's default heuristics
    // for determining the list of ranges to repair. In particular, "ranges"
    // overrides the setting of "primary_range".
    dht::token_range_vector ranges;
    // If start_token and end_token are set, they define a range which is
    // intersected with the ranges actually held by this node to decide what
    // to repair.
    sstring start_token;
    sstring end_token;
    // column_families is the list of column families to repair in the given
    // keyspace. If this list is empty (the default), all the column families
    // in this keyspace are repaired
    std::vector<sstring> column_families;
    // hosts specifies the list of known good hosts to repair with this host
    // (note that this host is required to also be on this list). For each
    // range repaired, only the relevant subset of the hosts (holding a
    // replica of this range) is used.
    std::vector<sstring> hosts;
    // The ignore_nodes specifies the list of nodes to ignore in this repair,
    // e.g., the user knows a node is down and wants to run repair without this
    // specific node.
    std::vector<sstring> ignore_nodes;
    // data_centers is used to restrict the repair to the local data center.
    // The node starting the repair must be in the data center; Issuing a
    // repair to a data center other than the named one returns an error.
    std::vector<sstring> data_centers;

    int ranges_parallelism = -1;

    bool small_table_optimization = false;

    repair_options(std::unordered_map<sstring, sstring> options) {
        bool_opt(primary_range, options, PRIMARY_RANGE_KEY);
        ranges_opt(ranges, options, RANGES_KEY);
        list_opt(column_families, options, COLUMNFAMILIES_KEY);
        list_opt(hosts, options, HOSTS_KEY);
        list_opt(ignore_nodes, options, IGNORE_NODES_KEY);
        list_opt(data_centers, options, DATACENTERS_KEY);
        // We currently do not support incremental repair. We could probably
        // ignore this option as it is just an optimization, but for now,
        // let's make it an error.
        bool incremental = false;
        bool_opt(incremental, options, INCREMENTAL_KEY);
        if (incremental) {
            throw std::runtime_error("unsupported incremental repair");
        }
        // We do not currently support the distinction between "parallel",
        // "sequential" and "dc parallel" repair, and operate the same for all
        // of them. Still, reject a value we do not recognize at all.
        parallelism_opt(options, PARALLELISM_KEY);
        string_opt(start_token, options, START_TOKEN);
        string_opt(end_token, options, END_TOKEN);

        bool trace = false;
        bool_opt(trace, options, TRACE_KEY);
        if (trace) {
            throw std::runtime_error("unsupported trace");
        }
        // Consume, ignore.
        int job_threads;
        int_opt(job_threads, options, JOB_THREADS_KEY);

        // The default, -1, means no user-specified ranges_parallelism is
        // applied, i.e. the per-task semaphore is not created at all. It is
        // an internal sentinel, the user is not allowed to ask for it. Any
        // non-positive value would create the semaphore with no units and
        // hang the repair forever, so only accept positive values.
        if (options.contains(RANGES_PARALLELISM_KEY)) {
            int_opt(ranges_parallelism, options, RANGES_PARALLELISM_KEY);
            if (ranges_parallelism < 1) {
                throw std::invalid_argument(format("invalid ranges_parallelism: {}. It must be a positive integer", ranges_parallelism));
            }
        }

        bool_opt(small_table_optimization, options, SMALL_TABLE_OPTIMIZATION_KEY);

        // The parsing code above removed from the map options we have parsed.
        // If anything is left there in the end, it's an unsupported option.
        if (!options.empty()) {
            throw std::runtime_error(fmt::format("unsupported repair options: {}",
                    options));
        }
    }

    static constexpr const char* PRIMARY_RANGE_KEY = "primaryRange";
    static constexpr const char* PARALLELISM_KEY = "parallelism";
    static constexpr const char* INCREMENTAL_KEY = "incremental";
    static constexpr const char* JOB_THREADS_KEY = "jobThreads";
    static constexpr const char* RANGES_KEY = "ranges";
    static constexpr const char* COLUMNFAMILIES_KEY = "columnFamilies";
    static constexpr const char* DATACENTERS_KEY = "dataCenters";
    static constexpr const char* HOSTS_KEY = "hosts";
    static constexpr const char* IGNORE_NODES_KEY = "ignore_nodes";
    static constexpr const char* TRACE_KEY = "trace";
    static constexpr const char* START_TOKEN = "startToken";
    static constexpr const char* END_TOKEN = "endToken";
    static constexpr const char* RANGES_PARALLELISM_KEY = "ranges_parallelism";
    static constexpr const char* SMALL_TABLE_OPTIMIZATION_KEY = "small_table_optimization";

    // Settings of "parallelism" option. Numbers must match Cassandra's
    // RepairParallelism enum, which is used by the caller.
    enum repair_parallelism {
        SEQUENTIAL=0, PARALLEL=1, DATACENTER_AWARE=2
    };

private:
    static void bool_opt(bool& var,
            std::unordered_map<sstring, sstring>& options,
            const sstring& key) {
        auto it = options.find(key);
        if (it != options.end()) {
            // Same parsing as Boolean.parseBoolean does:
            if (boost::algorithm::iequals(it->second, "true")) {
                var = true;
            } else {
                var = false;
            }
            options.erase(it);
        }
    }

    static void int_opt(int& var,
            std::unordered_map<sstring, sstring>& options,
            const sstring& key) {
        auto it = options.find(key);
        if (it != options.end()) {
            // Throw std::invalid_argument so that the REST API reports a bad
            // parameter (400) rather than an internal server error (500).
            var = utils::from_chars_exactly<int>(std::string_view(it->second), [] (std::string_view value) {
                return std::invalid_argument(format("cannot parse integer: '{}'", value));
            });
            options.erase(it);
        }
    }

    // Nodetool sends the "parallelism" option as the name of Cassandra's
    // RepairParallelism enum, e.g. "parallel", while other callers send the
    // ordinal of that enum, e.g. "1". Accept both spellings. The value itself
    // is unused, all we do is reject a value we do not recognize.
    static void parallelism_opt(std::unordered_map<sstring, sstring>& options,
            const sstring& key) {
        auto it = options.find(key);
        if (it == options.end()) {
            return;
        }
        static const std::unordered_map<sstring, repair_parallelism> names = {
            {"sequential", SEQUENTIAL},
            {"parallel", PARALLEL},
            {"dc_parallel", DATACENTER_AWARE},
        };
        const auto& value = it->second;
        auto unsupported = [] (std::string_view value) {
            return std::invalid_argument(format("unsupported repair parallelism: '{}'", value));
        };
        if (!names.contains(value)) {
            auto parallelism = utils::from_chars_exactly<int>(std::string_view(value), unsupported);
            if (parallelism != SEQUENTIAL && parallelism != PARALLEL && parallelism != DATACENTER_AWARE) {
                throw unsupported(std::string_view(value));
            }
        }
        options.erase(it);
    }

    static void string_opt(sstring& var,
            std::unordered_map<sstring, sstring>& options,
            const sstring& key) {
        auto it = options.find(key);
        if (it != options.end()) {
            var = it->second;
            options.erase(it);
        }
    }

    // A range is expressed as start_token:end token and multiple ranges can
    // be given as comma separated ranges(e.g. aaa:bbb,ccc:ddd).
    static void ranges_opt(dht::token_range_vector& var,
            std::unordered_map<sstring, sstring>& options,
                        const sstring& key) {
        auto it = options.find(key);
        if (it == options.end()) {
            return;
        }
        std::vector<sstring> range_strings;
        boost::split(range_strings, it->second, boost::algorithm::is_any_of(","));
        for (auto range : range_strings) {
            std::vector<sstring> token_strings;
            boost::split(token_strings, range, boost::algorithm::is_any_of(":"));
            if (token_strings.size() != 2) {
                throw(std::runtime_error("range must have two components "
                        "separated by ':', got '" + range + "'"));
            }
            auto tok_start = dht::token::from_sstring(token_strings[0]);
            auto tok_end = dht::token::from_sstring(token_strings[1]);
            auto rng = wrapping_interval<dht::token>(
                    ::wrapping_interval<dht::token>::bound(tok_start, false),
                    ::wrapping_interval<dht::token>::bound(tok_end, true));
            ::compat::unwrap_into(std::move(rng), dht::token_comparator(), [&] (dht::token_range&& x) {
                var.push_back(std::move(x));
            });
        }
        options.erase(it);
    }

    // A comma-separate list of strings
    static void list_opt(std::vector<sstring>& var,
            std::unordered_map<sstring, sstring>& options,
                        const sstring& key) {
        auto it = options.find(key);
        if (it == options.end()) {
            return;
        }
        std::vector<sstring> range_strings;
        boost::split(var, it->second, boost::algorithm::is_any_of(","));
        options.erase(it);
    }
};

future<> repair_service::do_repair_ranges(shard_repair_state& rstate, gc_clock::time_point flush_time) {
    // Repair tables in the keyspace one after another
    SCYLLA_ASSERT(rstate.table_names().size() == rstate.table_ids.size());
    for (size_t idx = 0; idx < rstate.table_ids.size(); idx++) {
        table_info table_info{
            .name = rstate.table_names()[idx],
            .id = rstate.table_ids[idx],
        };
        // repair all the ranges in limited parallelism
        rlogger.info("repair[{}]: Started to repair {} out of {} tables in keyspace={}, table={}, table_id={}, repair_reason={}",
                rstate.global_repair_id.uuid(), idx + 1, rstate.table_ids.size(), rstate.get_keyspace(), table_info.name, table_info.id, rstate.reason());
        co_await coroutine::parallel_for_each(rstate.ranges, [this, &rstate, table_info, flush_time] (auto&& range) -> future<> {
            // It is possible that most of the ranges are skipped. In this case
            // this lambda will just log a message and exit. With a lot of
            // ranges, this can result in stalls, as there are no opportunities
            // to yield when ranges are skipped. The yield below is meant to
            // prevent this.
            co_await coroutine::maybe_yield();

            rstate._topology_guard.check();
            // Get the system range parallelism
            auto permit = co_await seastar::get_units(get_repair_module().range_parallelism_semaphore(), 1);
            // Get the range parallelism specified by user
            auto user_permit = rstate._user_ranges_parallelism ? co_await seastar::get_units(*rstate._user_ranges_parallelism, 1) : semaphore_units<>();
            co_await repair_range(rstate, range, table_info, flush_time);
            if (2 * (rstate._ranges_complete + 1) > rstate.ranges_size()) {
                // The test that arms this injection releases it only after a
                // concurrent tablet migration (move_tablet, a raft topology
                // operation) completes. Under CI load that can take much longer
                // than 10s; a short timeout here would make wait_for_message
                // time out and escalate to on_internal_error, aborting the node.
                // Use the generous timeout convention used for topology-gated
                // injection sync points.
                co_await utils::get_local_injector().inject("repair_shard_repair_task_impl_do_repair_ranges", utils::wait_for_message(5min));
            }
            ++rstate._ranges_complete;
            if (rstate.reason() == streaming::stream_reason::bootstrap) {
                get_metrics().bootstrap_finished_ranges += rstate.small_table_optimization_ranges_reduced_factor;
            } else if (rstate.reason() == streaming::stream_reason::replace) {
                get_metrics().replace_finished_ranges += rstate.small_table_optimization_ranges_reduced_factor;
            } else if (rstate.reason() == streaming::stream_reason::rebuild) {
                get_metrics().rebuild_finished_ranges += rstate.small_table_optimization_ranges_reduced_factor;
            } else if (rstate.reason() == streaming::stream_reason::decommission) {
                get_metrics().decommission_finished_ranges += rstate.small_table_optimization_ranges_reduced_factor;
            } else if (rstate.reason() == streaming::stream_reason::removenode) {
                get_metrics().removenode_finished_ranges += rstate.small_table_optimization_ranges_reduced_factor;
            } else if (rstate.reason() == streaming::stream_reason::repair) {
                get_metrics().repair_finished_ranges_sum += rstate.small_table_optimization_ranges_reduced_factor;
                rstate.nr_ranges_finished++;
            }
            rlogger.debug("repair[{}]: node ops progress bootstrap={}, replace={}, rebuild={}, decommission={}, removenode={}, repair={}",
                rstate.global_repair_id.uuid(),
                get_metrics().bootstrap_finished_percentage(),
                get_metrics().replace_finished_percentage(),
                get_metrics().rebuild_finished_percentage(),
                get_metrics().decommission_finished_percentage(),
                get_metrics().removenode_finished_percentage(),
                get_metrics().repair_finished_percentage());
        });

        if (rstate.reason() != streaming::stream_reason::repair) {
            try {
                auto& table = rstate.db.local().find_column_family(table_info.id);
                rlogger.debug("repair[{}]: Trigger off-strategy compaction for keyspace={}, table={}",
                    rstate.global_repair_id.uuid(), table.schema()->ks_name(), table.schema()->cf_name());
                table.trigger_offstrategy_compaction();
            } catch (replica::no_such_column_family&) {
                // Ignore dropped table
            }
        }
    }
    co_return;
}

// repair_start() can run on any cpu; It runs on cpu0 the function
// do_repair_start(). The benefit of always running that function on the same
// CPU is that it allows us to keep some state (like a list of ongoing
// repairs). It is fine to always do this on one CPU, because the function
// itself does very little (mainly tell other nodes and CPUs what to do).
future<int> repair_service::do_repair_start(gms::gossip_address_map& addr_map, sstring keyspace, std::unordered_map<sstring, sstring> options_map) {
    get_repair_module().check_in_shutdown();
    if (is_disabled()) {
        co_return coroutine::return_exception(std::runtime_error("Repair service is disabled. No repairs will be started until it's re-enabled"));
    }

    auto& sharded_db = get_db();
    auto& db = sharded_db.local();

    // Note: Cassandra can, in some cases, decide immediately that there is
    // nothing to repair, and return 0. "nodetool repair" prints in this case
    // that "Nothing to repair for keyspace '...'". We don't have such a case
    // yet. The id field of repair_uniq_ids returned by next_repair_command()
    // will be >= 1.
    auto id = _repair_module->new_repair_uniq_id();
    rlogger.info("repair[{}]: starting user-requested repair for keyspace {}, repair id {}, options {}", id.uuid(), keyspace, id.id, options_map);

    repair_options options(options_map);

    std::vector<sstring> cfs =
        options.column_families.size() ? options.column_families : list_column_families(db, keyspace);
    if (cfs.empty()) {
        rlogger.info("repair[{}]: completed successfully: no tables to repair", id.uuid());
        co_return id.id;
    }

    {
        // Repair tables in table name order. Later we could repair in other
        // orders, e.g., smaller tables first.
        std::sort(cfs.begin(), cfs.end());

        size_t nr_tablet_table = 0;
        size_t nr_vnode_table = 0;
        for (auto& table_name : cfs) {
            auto& t = db.find_column_family(keyspace, table_name);
            if (t.uses_tablets()) {
                nr_tablet_table++;
            } else {
                nr_vnode_table++;
            }
        }

        if (nr_tablet_table != 0) {
            if (nr_vnode_table != 0) {
                throw std::invalid_argument("Mixed vnode table and tablet table");
            }
            throw tablets_unsupported();
        }
    }

    auto germs = make_lw_shared(co_await locator::make_global_static_effective_replication_map(sharded_db, keyspace));
    auto* ermp = germs->get().maybe_as_vnode_effective_replication_map();

    if (!ermp) {
        rlogger.info("repair[{}]: completed successfully: nothing to repair for keyspace {} with local replication strategy", id.uuid(), keyspace);
        co_return id.id;
    }

    auto& erm = *ermp;
    auto& topology = erm.get_token_metadata().get_topology();
    auto my_host_id = erm.get_topology().my_host_id();

    if (!_gossiper.local().is_normal(my_host_id)) {
        throw std::runtime_error("Node is not in NORMAL status yet!");
    }

    // If the "ranges" option is not explicitly specified, we repair all the
    // local ranges (the token ranges for which this node holds a replica of).
    // Each of these ranges may have a different set of replicas, so the
    // repair of each range is performed separately with repair_range().
    dht::token_range_vector ranges;
    if (options.ranges.size()) {
        // A requested range may span several vnode ranges with different
        // replica sets, while repair_range() assumes each range has a single
        // replica set (get_neighbors() resolves the replicas from the range's
        // end token alone). Intersect the requested ranges with the local
        // ranges, splitting them on vnode boundaries, so that each repaired
        // range has a uniform replica set. Portions of the requested ranges
        // this node is not a replica of are dropped, as the start_token and
        // end_token options below already do.
        auto local_ranges = co_await erm.get_ranges(my_host_id);
        dht::token_range_vector dropped_ranges;
        for (const auto& given_range : options.ranges) {
            // The parts of given_range not replicated by this node are
            // dropped; collect them to report the lost coverage below.
            dht::token_range_vector remaining = {given_range};
            for (const auto& local_range : local_ranges) {
                if (auto intersection_opt = given_range.intersection(local_range, dht::token_comparator())) {
                    dht::token_range_vector new_remaining;
                    for (const auto& r : remaining) {
                        auto subtracted = r.subtract(*intersection_opt, dht::token_comparator());
                        new_remaining.insert(new_remaining.end(), subtracted.begin(), subtracted.end());
                    }
                    remaining = std::move(new_remaining);
                    ranges.push_back(std::move(*intersection_opt));
                }
            }
            dropped_ranges.insert(dropped_ranges.end(), remaining.begin(), remaining.end());
            co_await coroutine::maybe_yield();
        }
        if (!dropped_ranges.empty()) {
            constexpr size_t max_ranges_to_log = 100;
            auto to_log = std::min(dropped_ranges.size(), max_ranges_to_log);
            rlogger.warn("repair[{}]: {} sub-range(s) of the requested ranges are not replicated by this node and will not be repaired: {}{}",
                    id.uuid(), dropped_ranges.size(),
                    dht::token_range_vector(dropped_ranges.begin(), dropped_ranges.begin() + to_log),
                    dropped_ranges.size() > max_ranges_to_log ? " and more" : "");
        }
        if (ranges.size() != options.ranges.size()) {
            rlogger.info("repair[{}]: split the requested ranges on the local replica-set boundaries: {} requested ranges resulted in {} ranges to repair",
                    id.uuid(), options.ranges.size(), ranges.size());
        }
    } else if (options.primary_range) {
        rlogger.info("primary-range repair");
        // when "primary_range" option is on, neither data_centers nor hosts
        // may be set, except data_centers may contain only local DC (-local)
        if (options.data_centers.size() == 1 &&
            options.data_centers[0] == topology.get_datacenter()) {
            // get_primary_ranges_within_dc() is similar to get_primary_ranges(),
            // but instead of each range being assigned just one primary owner
            // across the entire cluster, here each range is assigned a primary
            // owner in each of the DCs.
            ranges = co_await erm.get_primary_ranges_within_dc(my_host_id);
        } else if (options.data_centers.size() > 0 || options.hosts.size() > 0) {
            throw std::invalid_argument("You need to run primary range repair on all nodes in the cluster.");
        } else {
            ranges = co_await erm.get_primary_ranges(my_host_id);
        }
    } else {
        // get keyspace local ranges
        ranges = co_await erm.get_ranges(my_host_id);
    }

    if (!options.data_centers.empty() && !options.hosts.empty()) {
        throw std::invalid_argument("Cannot combine data centers and hosts options.");
    }

    if (!options.ignore_nodes.empty() && !options.hosts.empty()) {
        throw std::invalid_argument("Cannot combine ignore_nodes and hosts options.");
    }
    std::unordered_set<locator::host_id> ignore_nodes;
    for (const auto& n: options.ignore_nodes) {
        try {
            auto node = gms::inet_address(n);
            ignore_nodes.insert(_gossiper.local().get_host_id(node));
        } catch(...) {
            throw std::invalid_argument(fmt::format("Failed to parse node={} in ignore_nodes={} specified by user: {}",
                n, options.ignore_nodes, std::current_exception()));
        }
    }

    if (!options.start_token.empty() || !options.end_token.empty()) {
        if (!options.start_token.empty() && !options.end_token.empty() && options.start_token == options.end_token) {
            throw std::invalid_argument("Start and end tokens must be different.");
        }
        // Intersect the list of local ranges with the given token range,
        // dropping ranges with no intersection.
        std::optional<::wrapping_interval<dht::token>::bound> tok_start;
        std::optional<::wrapping_interval<dht::token>::bound> tok_end;
        if (!options.start_token.empty()) {
            tok_start = ::wrapping_interval<dht::token>::bound(
                dht::token::from_sstring(options.start_token),
                false);
        }
        if (!options.end_token.empty()) {
            tok_end = ::wrapping_interval<dht::token>::bound(
                dht::token::from_sstring(options.end_token),
                true);
        }
        auto wrange = wrapping_interval<dht::token>(tok_start, tok_end);
        dht::token_range_vector given_ranges;
        ::compat::unwrap_into(std::move(wrange), dht::token_comparator(), [&] (dht::token_range&& x) {
            given_ranges.push_back(std::move(x));
        });
        dht::token_range_vector intersections;
        for (const auto& range : ranges) {
            for (const auto& given_range : given_ranges) {
                auto intersection_opt = range.intersection(given_range, dht::token_comparator());
                if (intersection_opt) {
                    intersections.push_back(*intersection_opt);
                }
            }
        }
        ranges = std::move(intersections);
    }

    auto small_table_optimization = options.small_table_optimization;
    if (small_table_optimization) {
        auto range = dht::token_range(dht::token_range::bound(dht::minimum_token(), false), dht::token_range::bound(dht::maximum_token(), false));
        ranges = {range};
        rlogger.info("repair[{}]: Using small table optimization for keyspace={} tables={} range={}", id.uuid(), keyspace, cfs, range);
    }

    auto ranges_parallelism = options.ranges_parallelism == -1 ? std::nullopt : std::optional<int>(options.ranges_parallelism);
    tasks::task_manager::task_builder task_builder{_repair_module, format("{}", streaming::stream_reason::repair), id.uuid()};
    task_builder.set_sequence_number(id.id)
                .set_scope("keyspace")
                .set_progress_units("ranges")
                .set_keyspace(keyspace)
                .set_is_internal(tasks::is_internal::no)
                .set_is_abortable(tasks::is_abortable::yes)
                .set_is_user_task(tasks::is_user_task::yes)
                .set_workload_fn([workload = ranges.size() * cfs.size() * this_smp_shard_count()] () {
                    return make_ready_future<std::optional<double>>(workload);
                });
    auto task = co_await std::move(task_builder).build([module = _repair_module, keyspace = std::move(keyspace), germs, cfs = std::move(cfs), ranges = std::move(ranges), hosts = std::move(options.hosts), data_centers = std::move(options.data_centers), ignore_nodes = std::move(ignore_nodes), small_table_optimization, ranges_parallelism] (tasks::task_manager::task::impl& self) mutable {
        auto& rs = module->get_repair_service();
        return rs.run_user_requested_repair(std::move(germs), std::move(cfs), std::move(ranges), std::move(hosts), std::move(data_centers), std::move(ignore_nodes), small_table_optimization, ranges_parallelism, self.get_abort_source(), std::move(keyspace), self.info(), module->get_repair_uniq_id(self));
    });
    co_return id.id;
}

future<> repair_service::run_user_requested_repair(
        lw_shared_ptr<locator::global_static_effective_replication_map> germs,
        std::vector<sstring> cfs,
        dht::token_range_vector ranges,
        std::vector<sstring> hosts,
        std::vector<sstring> data_centers,
        std::unordered_set<locator::host_id> ignore_nodes,
        bool small_table_optimization,
        std::optional<int> ranges_parallelism,
        abort_source& as,
        sstring keyspace,
        tasks::task_info task_data,
        repair_uniq_id id) {
    auto& sharded_db = get_db();
    auto& db = sharded_db.local();

    auto f = co_await coroutine::as_future(_repair_module->run(id, [this, &db, id, keyspace = std::move(keyspace), germs = std::move(germs),
            cfs = std::move(cfs), ranges = std::move(ranges), hosts = std::move(hosts), data_centers = std::move(data_centers), ignore_nodes = std::move(ignore_nodes), &task_as = as, small_table_optimization, ranges_parallelism, task_data = std::move(task_data)] () mutable {
        auto uuid = node_ops_id{id.uuid().uuid()};
        auto start_time = std::chrono::steady_clock::now();

        std::list<locator::host_id> participants;
        if (small_table_optimization) {
            auto normal_nodes = germs->get().get_token_metadata().get_normal_token_owners();
            participants = std::list<locator::host_id>(normal_nodes.begin(), normal_nodes.end());
        } else {
            participants = get_hosts_participating_in_repair(_gossiper.local(), germs->get(), keyspace, ranges, data_centers, hosts, ignore_nodes).get();
        }
        auto flush = flush_hints(id, keyspace, cfs, ignore_nodes, task_as, false).get();
        auto needs_flush_before_repair = flush.needed;
        auto hints_batchlog_flushed = flush.flushed;
        auto flush_time = flush.flush_time;

        std::vector<future<>> repair_results;
        repair_results.reserve(this_smp_shard_count());
        auto table_ids = get_table_ids(db, keyspace, cfs);
        abort_source as;
        auto off_strategy_updater = seastar::async([this, uuid = uuid.uuid(), &table_ids, &participants, &as] {
            auto tables = std::list<table_id>(table_ids.begin(), table_ids.end());
            auto req = node_ops_cmd_request(node_ops_cmd::repair_updater, node_ops_id{uuid}, {}, {}, {}, {}, std::move(tables));
            auto update_interval = std::chrono::seconds(30);
            while (!as.abort_requested()) {
                sleep_abortable(update_interval, as).get();
                parallel_for_each(participants, [this, uuid, &req] (locator::host_id node) {
                    return ser::node_ops_rpc_verbs::send_node_ops_cmd(&_messaging, node, req).then([uuid, node] (node_ops_cmd_response resp) {
                        rlogger.debug("repair[{}]: Got node_ops_cmd::repair_updater response from node={}", uuid, node);
                    }).handle_exception([uuid, node] (std::exception_ptr ep) {
                        rlogger.warn("repair[{}]: Failed to send node_ops_cmd::repair_updater to node={}", uuid, node);
                    });
                }).get();
            }
        });
        auto stop_off_strategy_updater = defer([uuid, &off_strategy_updater, &as] () mutable noexcept {
            try {
                rlogger.info("repair[{}]: Started to shutdown off-strategy compaction updater", uuid);
                if (!as.abort_requested()) {
                    as.request_abort();
                }
                off_strategy_updater.get();
            } catch (const seastar::sleep_aborted& ignored) {
            } catch (...) {
                rlogger.warn("repair[{}]: Found error in off-strategy compaction updater: {:t}", uuid, std::current_exception());
            }
            rlogger.info("repair[{}]: Finished to shutdown off-strategy compaction updater", uuid);
        });

        auto cleanup_repair_range_history = defer([this, uuid] () mutable noexcept {
            try {
                cleanup_history(tasks::task_id{uuid.uuid()}).get();
            } catch (...) {
                rlogger.warn("repair[{}]: Failed to cleanup history: {:t}", uuid, std::current_exception());
            }
        });

        task_as.check();

        for (auto shard : std::views::iota(0u, this_smp_shard_count())) {
            auto f = container().invoke_on(shard, [keyspace, table_ids, id, ranges, needs_flush_before_repair, hints_batchlog_flushed, flush_time, ranges_parallelism, small_table_optimization,
                    data_centers, hosts, ignore_nodes, task_data, germs] (repair_service& local_repair) mutable -> future<> {
                local_repair.get_metrics().repair_total_ranges_sum += ranges.size();
                auto rstate = make_lw_shared<shard_repair_state>(local_repair, std::move(keyspace),
                        germs->get().shared_from_this(), std::move(ranges), std::move(table_ids),
                        id, std::move(data_centers), std::move(hosts), std::move(ignore_nodes), std::unordered_map<dht::token_range, repair_neighbors>{}, streaming::stream_reason::repair, needs_flush_before_repair, hints_batchlog_flushed, small_table_optimization, ranges_parallelism,
                        service::default_session_id);
                auto task = co_await local_repair._repair_module->start_shard_repair_task(task_data, std::move(rstate), flush_time);
                co_await task->done();
            });
            repair_results.push_back(std::move(f));
        }
        when_all(repair_results.begin(), repair_results.end()).then([] (std::vector<future<>> results) mutable {
            std::vector<sstring> errors;
            for (unsigned shard = 0; shard < results.size(); shard++) {
                auto& f = results[shard];
                if (f.failed()) {
                    auto ep = f.get_exception();
                    errors.push_back(format("shard {}: {}", shard, ep));
                }
            }
            if (!errors.empty()) {
                return make_exception_future<>(std::runtime_error(fmt::format("{}", errors)));
            }
            return make_ready_future<>();
        }).get();
        auto duration = std::chrono::duration<float>(std::chrono::steady_clock::now() - start_time);
        rlogger.info("repair[{}]: Finished user-requested repair for vnode keyspace={} tables={} repair_id={} duration={}", id.uuid(), keyspace, cfs, id.id, duration);
    }));

    if (f.failed()) {
        auto ep = f.get_exception();
        rlogger.warn("repair[{}]: user-requested repair failed: {}", id.uuid(), ep);
        // If abort was requested, throw abort_requested_exception instead of wrapped exceptions from all shards,
        // so that it could be properly handled by callers.
        _repair_module->check_in_shutdown();
        co_await coroutine::return_exception_ptr(std::move(ep));
    }
}

future<int> repair_start(seastar::sharded<repair_service>& repair, sharded<gms::gossip_address_map>& am,
        sstring keyspace, std::unordered_map<sstring, sstring> options) {
    return repair.invoke_on(0, [keyspace = std::move(keyspace), options = std::move(options), &am] (repair_service& local_repair) {
        return local_repair.do_repair_start(am.local(), std::move(keyspace), std::move(options));
    });
}

future<std::vector<int>> repair_service::get_active_repairs() {
    return container().invoke_on(0, [] (repair_service& rs) {
        return rs.get_repair_module().get_active();
    });
}

future<repair_status> repair_service::get_status(int id) {
    return container().invoke_on(0, [id] (repair_service& rs) {
        return rs.get_repair_module().get(id);
    });
}

future<repair_status> repair_service::await_completion(int id, std::chrono::steady_clock::time_point timeout) {
    return container().invoke_on(0, [id, timeout] (repair_service& rs) {
        return rs.get_repair_module().repair_await_completion(id, timeout);
    });
}

future<> repair_service::shutdown() {
    co_await _repair_module->abort_and_wait_for_running_repairs();
    co_await remove_repair_meta();
}

future<> repair_service::abort_all() {
    return container().invoke_on_all([] (repair_service& rs) {
        return rs.get_repair_module().abort_all_repairs();
    });
}

future<> repair_service::sync_data_using_repair(
        sstring keyspace,
        locator::effective_replication_map_ptr erm,
        dht::token_range_vector ranges,
        std::unordered_map<dht::token_range, repair_neighbors> neighbors,
        streaming::stream_reason reason,
        shared_ptr<node_ops_info> ops_info,
        service::frozen_topology_guard frozen_topology_guard) {
    if (ranges.empty()) {
        co_return;
    }

    SCYLLA_ASSERT(this_shard_id() == 0);
    auto id = _repair_module->new_repair_uniq_id();
    // If the operation was already aborted, bail out instead of creating
    // a task for it.
    if (ops_info && ops_info->as) {
        ops_info->as->check();
    }
    // The number of tables in the keyspace, discovered while the task runs.
    // Shared between the action and the workload callback.
    auto cfs_size = make_lw_shared<size_t>(0);
    tasks::task_manager::task_builder task_builder{_repair_module, format("{}", reason), id.uuid()};
    task_builder.set_sequence_number(id.id)
                .set_scope("keyspace")
                .set_progress_units("ranges")
                .set_keyspace(keyspace)
                .set_is_internal(tasks::is_internal::no)
                // A task driven by a node operation is aborted by the operation,
                // not through the task manager API.
                .set_is_abortable(tasks::is_abortable(!(ops_info && ops_info->as)))
                .set_workload_fn([cfs_size, nranges = ranges.size()] () {
                    return make_ready_future<std::optional<double>>(*cfs_size ? std::make_optional<double>(nranges * *cfs_size * this_smp_shard_count()) : std::nullopt);
                });
    auto task = co_await std::move(task_builder).build([module = _repair_module, keyspace = std::move(keyspace), ranges = std::move(ranges), neighbors = std::move(neighbors), reason, ops_as = ops_info ? ops_info->as : nullptr, abort_subscription = optimized_optional<abort_source::subscription>{}, frozen_topology_guard, cfs_size] (tasks::task_manager::task::impl& self) mutable {
        if (ops_as) {
            abort_subscription = ops_as->subscribe([&self] () noexcept {
                self.abort();
            });
            if (!abort_subscription) {
                // The operation was aborted after the check above, before the
                // task started.
                self.abort();
            }
        }
        auto& rs = module->get_repair_service();
        return rs.run_data_sync_repair(*cfs_size, std::move(ranges), std::move(neighbors), reason, self.get_abort_source(), frozen_topology_guard, std::move(keyspace), self.info(), module->get_repair_uniq_id(self));
    });
    co_await task->done();
}

future<> repair_service::run_data_sync_repair(
        size_t& cfs_size,
        dht::token_range_vector ranges,
        std::unordered_map<dht::token_range, repair_neighbors> neighbors,
        streaming::stream_reason reason,
        abort_source& as,
        service::frozen_topology_guard frozen_topology_guard,
        sstring keyspace,
        tasks::task_info task_data,
        repair_uniq_id id) {
    auto& sharded_db = get_db();
    auto& db = sharded_db.local();
    auto germs_fut = co_await coroutine::as_future(locator::make_global_static_effective_replication_map(sharded_db, keyspace));
    if (germs_fut.failed()) {
        auto ex = germs_fut.get_exception();
        if (try_catch<data_dictionary::no_such_keyspace>(ex)) {
            rlogger.warn("sync data: keyspace {} does not exist, skipping", keyspace);
            co_return;
        }
        co_await coroutine::return_exception_ptr(std::move(ex));
    }
    auto germs = make_lw_shared(germs_fut.get());

    // Partition the tables of the keyspace into those that should use the small
    // table optimization and the rest. Both groups are repaired in the same
    // operation, but the small group syncs the whole ring as a single range from
    // all replicas, while the rest use the ranges and neighbors computed by the
    // node operation driver.
    auto cfs = list_column_families(db, keyspace);
    cfs_size = cfs.size();
    if (cfs.empty()) {
        rlogger.warn("repair[{}]: sync data for keyspace={}, no table in this keyspace", id.uuid(), keyspace);
        co_return;
    }
    // The set of replica nodes this operation syncs from, used to probe table
    // sizes for the size based small table optimization auto-detection.
    std::unordered_set<locator::host_id> neighbor_nodes;
    for (auto& [_, neighbor] : neighbors) {
        for (auto& n : neighbor.all) {
            neighbor_nodes.insert(n);
        }
    }
    auto neighbor_nodes_vec = std::vector<locator::host_id>(neighbor_nodes.begin(), neighbor_nodes.end());

    auto [small_cfs, normal_cfs] = co_await partition_tables_for_small_table_optimization(
            *this, db, id, keyspace, std::move(cfs), reason, neighbor_nodes_vec);

    auto start_time = std::chrono::steady_clock::now();
    rlogger.info("repair[{}]: sync data for keyspace={}, status=started, reason={}, small_table_optimization_tables={}, normal_tables={}",
            id.uuid(), keyspace, reason, small_cfs.size(), normal_cfs.size());
    auto f = co_await coroutine::as_future(_repair_module->run(id, [this, id, &db, keyspace, small_cfs = std::move(small_cfs), normal_cfs = std::move(normal_cfs), germs = std::move(germs), ranges = std::move(ranges), neighbors = std::move(neighbors), reason = reason, &task_as = as, frozen_topology_guard = frozen_topology_guard, task_data = std::move(task_data)] () mutable {
        // A group of tables to be repaired together with a common set of ranges
        // and neighbors.
        struct repair_group {
            std::vector<table_id> table_ids;
            dht::token_range_vector ranges;
            std::unordered_map<dht::token_range, repair_neighbors> neighbors;
            bool small_table_optimization;
            size_t ranges_reduced_factor;
        };
        std::vector<repair_group> groups;
        if (!normal_cfs.empty()) {
            groups.push_back(repair_group{get_table_ids(db, keyspace, normal_cfs), ranges, neighbors, false, 1});
        }
        if (!small_cfs.empty()) {
            auto range = dht::token_range(dht::token_range::bound(dht::minimum_token(), false), dht::token_range::bound(dht::maximum_token(), false));
            std::unordered_set<locator::host_id> nodes;
            for (auto& [_, neighbor] : neighbors) {
                for (auto& n : neighbor.all) {
                    nodes.insert(n);
                }
            }
            auto nodes_vec = std::vector<locator::host_id>(nodes.begin(), nodes.end());
            groups.push_back(repair_group{get_table_ids(db, keyspace, small_cfs), {range},
                    {{range, repair_neighbors(nodes_vec, nodes_vec)}}, true, ranges.size()});
        }

        std::vector<future<>> repair_results;
        repair_results.reserve(groups.size() * this_smp_shard_count());
        task_as.check();
        for (auto& group : groups) {
            for (auto shard : std::views::iota(0u, this_smp_shard_count())) {
                auto f = container().invoke_on(shard, [keyspace, table_ids = group.table_ids, id, ranges_reduced_factor = group.ranges_reduced_factor, group_ranges = group.ranges, group_neighbors = group.neighbors, reason, germs, small_table_optimization = group.small_table_optimization, task_data, frozen_topology_guard] (repair_service& local_repair) mutable -> future<> {
                    auto data_centers = std::vector<sstring>();
                    auto hosts = std::vector<sstring>();
                    auto ignore_nodes = std::unordered_set<locator::host_id>();
                    bool hints_batchlog_flushed = false;
                    auto ranges_parallelism = std::nullopt;
                    auto flush_time = gc_clock::time_point();
                    auto rstate = make_lw_shared<shard_repair_state>(local_repair, std::move(keyspace),
                            germs->get().shared_from_this(), std::move(group_ranges), std::move(table_ids),
                            id, std::move(data_centers), std::move(hosts), std::move(ignore_nodes), std::move(group_neighbors), reason, false, hints_batchlog_flushed, small_table_optimization, ranges_parallelism,
                            frozen_topology_guard, tablet_repair_sched_info{}, ranges_reduced_factor);
                    auto task = co_await local_repair._repair_module->start_shard_repair_task(task_data, std::move(rstate), flush_time);
                    co_await task->done();
                });
                repair_results.push_back(std::move(f));
            }
        }
        when_all(repair_results.begin(), repair_results.end()).then([] (std::vector<future<>> results) mutable {
            std::vector<sstring> errors;
            for (unsigned i = 0; i < results.size(); i++) {
                auto& f = results[i];
                if (f.failed()) {
                    auto ep = f.get_exception();
                    errors.push_back(format("{}", ep));
                }
            }
            if (!errors.empty()) {
                return make_exception_future<>(std::runtime_error(fmt::format("{}", errors)));
            }
            return make_ready_future<>();
        }).get();
    }));

    if (f.failed()) {
        auto ep = f.get_exception();
        if (!db.has_keyspace(keyspace)) {
            rlogger.warn("repair[{}]: sync data for keyspace={}, status=failed: keyspace does not exist any more, ignoring it, {}", id.uuid(), keyspace, ep);
        } else {
            rlogger.warn("repair[{}]: sync data for keyspace={}, status=failed: {}", id.uuid(), keyspace,  ep);
            // If abort was requested, throw abort_requested_exception instead of wrapped exceptions from all shards,
            // so that it could be properly handled by callers.
            get_repair_module().check_in_shutdown();
            co_await coroutine::return_exception_ptr(std::move(ep));
        }
    }
    auto duration = std::chrono::duration<float>(std::chrono::steady_clock::now() - start_time);
    rlogger.info("repair[{}]: sync data for keyspace={}, status=succeeded, reason={}, duration={}",
            id.uuid(), keyspace, reason, duration);
}

future<> repair_service::bootstrap_with_repair(locator::token_metadata_ptr tmptr, std::unordered_set<dht::token> bootstrap_tokens, service::frozen_topology_guard frozen_topology_guard) {
    SCYLLA_ASSERT(this_shard_id() == 0);
    auto reason = streaming::stream_reason::bootstrap;
    return seastar::async([this, tmptr = std::move(tmptr), tokens = std::move(bootstrap_tokens), reason, frozen_topology_guard = std::move(frozen_topology_guard)] () mutable {
        auto& db = get_db().local();
        auto ks_erms = db.get_non_local_strategy_keyspaces_erms();
        auto& topology = tmptr->get_topology();
        auto myloc = topology.get_location();
        auto myid = tmptr->get_my_id();
        // Calculate number of ranges to sync data
        size_t nr_ranges_total = 0;
        for (const auto& [keyspace_name, erm] : ks_erms) {
            if (!db.has_keyspace(keyspace_name)) {
                continue;
            }
            auto nr_tables = get_nr_tables(db, keyspace_name);
            bool small_table_optimization = should_enable_small_table_optimization_for_rbno(_config.enable_small_table_optimization_for_rbno(), keyspace_name, reason);
            if (small_table_optimization) {
                nr_ranges_total += 1 * nr_tables;
                continue;
            }
            auto& strat = erm->get_replication_strategy();
            dht::token_range_vector desired_ranges = strat.get_pending_address_ranges(tmptr, tokens, myid, myloc).get();
            seastar::thread::maybe_yield();
            nr_ranges_total += desired_ranges.size() * nr_tables;
        }
        container().invoke_on_all([nr_ranges_total] (repair_service& rs) {
            rs.get_metrics().bootstrap_finished_ranges = 0;
            rs.get_metrics().bootstrap_total_ranges = nr_ranges_total;
        }).get();
        rlogger.info("bootstrap_with_repair: started with keyspaces={}, nr_ranges_total={}", ks_erms | std::views::keys, nr_ranges_total);
        for (const auto& [keyspace_name, erm] : ks_erms) {
            if (!db.has_keyspace(keyspace_name)) {
                rlogger.info("bootstrap_with_repair: keyspace={} does not exist any more, ignoring it", keyspace_name);
                continue;
            }
            bool small_table_optimization = should_enable_small_table_optimization_for_rbno(_config.enable_small_table_optimization_for_rbno(), keyspace_name, reason);
            dht::token_range_vector desired_ranges;
            //Collects the source that will have its range moved to the new node
            std::unordered_map<dht::token_range, repair_neighbors> range_sources;
            auto nr_tables = get_nr_tables(db, keyspace_name);
          if (small_table_optimization) {
            try {
                auto germs = make_lw_shared(locator::make_global_static_effective_replication_map(get_db(), keyspace_name).get());
                auto nodes = germs->get().get_token_metadata().get_normal_token_owners();
                auto range = dht::token_range(dht::token_range::bound(dht::minimum_token(), false), dht::token_range::bound(dht::maximum_token(), false));
                auto nodes_vec = std::vector<locator::host_id>(nodes.begin(), nodes.end());
                desired_ranges = {range};
                range_sources = {{range, repair_neighbors(nodes_vec, nodes_vec)}};
                rlogger.info("bootstrap_with_repair: started with keyspace={}, nr_ranges={}, nr_tables={}, small_table_optimization=true",
                        keyspace_name, desired_ranges.size() * nr_tables, nr_tables);
            } catch (data_dictionary::no_such_keyspace) {
                rlogger.info("bootstrap_with_repair: keyspace={} does not exist any more, ignoring it", keyspace_name);
                continue;
            }
          } else {
            auto& strat = erm->get_replication_strategy();
            desired_ranges = strat.get_pending_address_ranges(tmptr, tokens, myid, myloc).get();
            bool find_node_in_local_dc_only = strat.get_type() == locator::replication_strategy_type::network_topology;
            bool everywhere_topology = strat.get_type() == locator::replication_strategy_type::everywhere_topology;
            auto replication_factor = erm->get_replication_factor();

            //Active ranges
            auto metadata_clone = tmptr->clone_only_token_map().get();
            auto range_addresses = strat.get_range_host_ids(metadata_clone).get();

            //Pending ranges
            metadata_clone.update_topology(myid, myloc, locator::node::state::bootstrapping);
            metadata_clone.update_normal_tokens(tokens, myid).get();
            auto pending_range_addresses = strat.get_range_host_ids(metadata_clone).get();
            metadata_clone.clear_gently().get();

            rlogger.info("bootstrap_with_repair: started with keyspace={}, nr_ranges={}, nr_tables={}", keyspace_name, desired_ranges.size() * nr_tables, nr_tables);
            for (auto& desired_range : desired_ranges) {
                for (auto& x : range_addresses) {
                    const wrapping_interval<dht::token>& src_range = x.first;
                    seastar::thread::maybe_yield();
                    if (src_range.contains(desired_range, dht::token_comparator{})) {
                        std::vector<locator::host_id> old_endpoints(x.second.begin(), x.second.end());
                        auto it = pending_range_addresses.find(desired_range);
                        if (it == pending_range_addresses.end()) {
                            throw std::runtime_error(format("Can not find desired_range = {} in pending_range_addresses", desired_range));
                        }

                        std::unordered_set<locator::host_id> new_endpoints(it->second.begin(), it->second.end());
                        rlogger.debug("bootstrap_with_repair: keyspace={}, range={}, old_endpoints={}, new_endpoints={}",
                                keyspace_name, desired_range, old_endpoints, new_endpoints);
                        // Due to CASSANDRA-5953 we can have a higher RF then we have endpoints.
                        // So we need to be careful to only be strict when endpoints == RF
                        // That is we can only have RF >= old_endpoints.size().
                        // 1) If RF > old_endpoints.size(), it means no node is
                        // going to lose the ownership of the range, so there
                        // is no need to choose a mandatory neighbor to sync
                        // data from.
                        // 2) If RF = old_endpoints.size(), it means one node is
                        // going to lose the ownership of the range, we need to
                        // choose it as the mandatory neighbor to sync data
                        // from.
                        std::vector<locator::host_id> mandatory_neighbors;
                        // All neighbors
                        std::vector<locator::host_id> neighbors;
                        auto get_node_losing_the_ranges = [&, &keyspace_name = keyspace_name] (const std::vector<locator::host_id>& old_nodes, const std::unordered_set<locator::host_id>& new_nodes) {
                            // Remove the new nodes from the old nodes list, so
                            // that it contains only the node that will lose
                            // the ownership of the range.
                            auto nodes = old_nodes |
                                    std::views::filter([&] (const locator::host_id& node) { return !new_nodes.contains(node); }) |
                                    std::ranges::to<std::vector>();
                            if (nodes.size() != 1) {
                                throw std::runtime_error(fmt::format("bootstrap_with_repair: keyspace={}, range={}, expected 1 node losing range but found {} nodes={}",
                                        keyspace_name, desired_range, nodes.size(), nodes));
                            }
                            return nodes;
                        };
                        auto get_rf_in_local_dc = [&, &keyspace_name = keyspace_name] () {
                            size_t rf_in_local_dc = replication_factor;
                            if (strat.get_type() == locator::replication_strategy_type::network_topology) {
                                auto nts = dynamic_cast<const locator::network_topology_strategy*>(&strat);
                                if (!nts) {
                                    throw std::runtime_error(format("bootstrap_with_repair: keyspace={}, range={}, failed to cast to network_topology_strategy",
                                            keyspace_name, desired_range));
                                }
                                rf_in_local_dc = nts->get_replication_factor(myloc.dc);
                            }
                            return rf_in_local_dc;
                        };
                        auto get_old_endpoints_in_local_dc = [&] () {
                            return old_endpoints |
                                std::views::filter([&] (const locator::host_id& node) {
                                    return topology.get_datacenter(node) == myloc.dc;
                                }) |
                                std::ranges::to<std::vector>();
                        };
                        auto old_endpoints_in_local_dc = get_old_endpoints_in_local_dc();
                        auto rf_in_local_dc = get_rf_in_local_dc();
                        if (everywhere_topology) {
                            neighbors = old_endpoints_in_local_dc.empty() ? old_endpoints : old_endpoints_in_local_dc;
                            rlogger.debug("bootstrap_with_repair: keyspace={}, range={}, old_endpoints={}, new_endpoints={}, old_endpoints_in_local_dc={}, neighbors={}",
                                    keyspace_name, desired_range, old_endpoints, new_endpoints, old_endpoints_in_local_dc, neighbors);
                        } else if (old_endpoints.size() == replication_factor) {
                            // For example, with RF = 3 and 3 nodes n1, n2, n3
                            // in the cluster, n4 is bootstrapped, old_replicas
                            // = {n1, n2, n3}, new_replicas = {n1, n2, n4}, n3
                            // is losing the range. Choose the bootstrapping
                            // node n4 to run repair to sync with the node
                            // losing the range n3
                            mandatory_neighbors = get_node_losing_the_ranges(old_endpoints, new_endpoints);
                            neighbors = mandatory_neighbors;
                        } else if (old_endpoints.size() < replication_factor) {
                          if (!find_node_in_local_dc_only) {
                            neighbors = old_endpoints;
                          } else {
                            if (old_endpoints_in_local_dc.size() == rf_in_local_dc) {
                                // Local DC has enough replica nodes.
                                mandatory_neighbors = get_node_losing_the_ranges(old_endpoints_in_local_dc, new_endpoints);
                                neighbors = mandatory_neighbors;
                            } else if (old_endpoints_in_local_dc.size() == 0) {
                                // Local DC has zero replica node.
                                // Reject the operation
                                throw std::runtime_error(format("bootstrap_with_repair: keyspace={}, range={}, no existing node in local dc",
                                        keyspace_name, desired_range));
                            } else if (old_endpoints_in_local_dc.size() < rf_in_local_dc) {
                                // Local DC does not have enough replica nodes.
                                // For example, with RF = 3, 2 nodes n1, n2 in the
                                // cluster, n3 is bootstrapped, old_replicas={n1, n2},
                                // new_replicas={n1, n2, n3}. No node is losing
                                // ranges. The bootstrapping node n3 has to sync
                                // with n1 and n2, otherwise n3 might get the old
                                // replica and make the total old replica be 2,
                                // which makes the quorum read incorrect.
                                // Choose the bootstrapping node n3 to reun repair
                                // to sync with n1 and n2.
                                size_t nr_nodes_to_sync_with = std::min<size_t>(rf_in_local_dc / 2 + 1, old_endpoints_in_local_dc.size());
                                neighbors = old_endpoints_in_local_dc;
                                neighbors.resize(nr_nodes_to_sync_with);
                            } else {
                                throw std::runtime_error(format("bootstrap_with_repair: keyspace={}, range={}, wrong number of old_endpoints_in_local_dc={}, rf_in_local_dc={}",
                                        keyspace_name, desired_range, old_endpoints_in_local_dc.size(), rf_in_local_dc));
                            }
                          }
                        } else {
                            throw std::runtime_error(fmt::format("bootstrap_with_repair: keyspace={}, range={}, wrong number of old_endpoints={}, rf={}",
                                        keyspace_name, desired_range, old_endpoints, replication_factor));
                        }
                        rlogger.debug("bootstrap_with_repair: keyspace={}, range={}, neighbors={}, mandatory_neighbors={}",
                                keyspace_name, desired_range, neighbors, mandatory_neighbors);
                        range_sources[desired_range] = repair_neighbors(std::move(neighbors), std::move(mandatory_neighbors));
                    }
                }
            }
          }
            auto nr_ranges = desired_ranges.size();
            sync_data_using_repair(keyspace_name, erm, std::move(desired_ranges), std::move(range_sources), reason, nullptr, frozen_topology_guard).get();
            rlogger.info("bootstrap_with_repair: finished with keyspace={}, nr_ranges={}, nr_tables={}", keyspace_name, nr_ranges * nr_tables, nr_tables);
        }
        rlogger.info("bootstrap_with_repair: finished with keyspaces={}", ks_erms | std::views::keys);
    }).finally([this, reason] { return reset_node_ops_progress(reason); });
}

future<> repair_service::reset_node_ops_progress(streaming::stream_reason reason) {
    return container().invoke_on_all([reason] (repair_service& rs) {
        if (reason == streaming::stream_reason::bootstrap) {
            rs.get_metrics().bootstrap_finished_ranges = 0;
            rs.get_metrics().bootstrap_total_ranges = 0;
        } else if (reason == streaming::stream_reason::replace) {
            rs.get_metrics().replace_finished_ranges = 0;
            rs.get_metrics().replace_total_ranges = 0;
        } else if (reason == streaming::stream_reason::rebuild) {
            rs.get_metrics().rebuild_finished_ranges = 0;
            rs.get_metrics().rebuild_total_ranges = 0;
        } else if (reason == streaming::stream_reason::decommission) {
            rs.get_metrics().decommission_finished_ranges = 0;
            rs.get_metrics().decommission_total_ranges = 0;
        } else if (reason == streaming::stream_reason::removenode) {
            rs.get_metrics().removenode_finished_ranges = 0;
            rs.get_metrics().removenode_total_ranges = 0;
        };
    });
}

future<> repair_service::do_decommission_removenode_with_repair(locator::token_metadata_ptr tmptr, locator::host_id leaving_node_id, shared_ptr<node_ops_info> ops, streaming::stream_reason reason, service::frozen_topology_guard frozen_topology_guard) {
    SCYLLA_ASSERT(this_shard_id() == 0);
    return seastar::async([this, tmptr = std::move(tmptr), leaving_node_id = std::move(leaving_node_id), ops, frozen_topology_guard = std::move(frozen_topology_guard)] () mutable {
        auto& db = get_db().local();
        auto& topology = tmptr->get_topology();
        auto myhostid = topology.my_host_id();
        auto ks_erms = db.get_non_local_strategy_keyspaces_erms();
        auto local_dc = topology.get_datacenter();
        bool is_removenode = myhostid != leaving_node_id;
        auto op = is_removenode ? "removenode_with_repair" : "decommission_with_repair";
        streaming::stream_reason reason = is_removenode ? streaming::stream_reason::removenode : streaming::stream_reason::decommission;
        size_t nr_ranges_total = 0;
        for (const auto& [keyspace_name, erm] : ks_erms) {
            dht::token_range_vector ranges = erm->get_ranges(leaving_node_id).get();
            auto nr_tables = get_nr_tables(db, keyspace_name);
            nr_ranges_total += ranges.size() * nr_tables;
        }
        if (reason == streaming::stream_reason::decommission) {
            container().invoke_on_all([nr_ranges_total] (repair_service& rs) {
                rs.get_metrics().decommission_finished_ranges = 0;
                rs.get_metrics().decommission_total_ranges = nr_ranges_total;
            }).get();
        } else if (reason == streaming::stream_reason::removenode) {
            container().invoke_on_all([nr_ranges_total] (repair_service& rs) {
                rs.get_metrics().removenode_finished_ranges = 0;
                rs.get_metrics().removenode_total_ranges = nr_ranges_total;
            }).get();
        }
        auto get_ignore_nodes = [ops] () -> std::list<locator::host_id> {
            static std::list<locator::host_id> no_ignore_nodes;
            return ops ? ops->ignore_nodes : no_ignore_nodes;
        };
        rlogger.info("{}: started with keyspaces={}, leaving_node={}, ignore_nodes={}", op, ks_erms | std::views::keys, leaving_node_id, get_ignore_nodes());
        for (const auto& [keyspace_name, erm] : ks_erms) {
            if (!db.has_keyspace(keyspace_name)) {
                rlogger.info("{}: keyspace={} does not exist any more, ignoring it", op, keyspace_name);
                continue;
            }
            auto& strat = erm->get_replication_strategy();
            // First get all ranges the leaving node is responsible for
            dht::token_range_vector ranges = erm->get_ranges(leaving_node_id).get();
            auto nr_tables = get_nr_tables(db, keyspace_name);
            rlogger.info("{}: started with keyspace={}, leaving_node={}, nr_ranges={}", op, keyspace_name, leaving_node_id, ranges.size() * nr_tables);
            size_t nr_ranges_total = ranges.size() * nr_tables;
            size_t nr_ranges_skipped = 0;
            std::unordered_map<dht::token_range, locator::host_id_set> current_replica_endpoints;
            // Find (for each range) all nodes that store replicas for these ranges as well
            for (auto& r : ranges) {
                auto end_token = r.end() ? r.end()->value() : dht::maximum_token();
                auto eps = strat.calculate_natural_endpoints(end_token, *tmptr).get();
                current_replica_endpoints.emplace(r, std::move(eps));
                seastar::thread::maybe_yield();
            }
            auto temp = tmptr->clone_after_all_left().get();
            // leaving_node might or might not be 'leaving'. If it was not leaving (that is, removenode
            // command was used), it is still present in temp and must be removed.
            if (temp.is_normal_token_owner(leaving_node_id)) {
                temp.remove_endpoint(leaving_node_id);
            }
            std::unordered_map<dht::token_range, repair_neighbors> range_sources;
            dht::token_range_vector ranges_for_removenode;
            bool find_node_in_local_dc_only = strat.get_type() == locator::replication_strategy_type::network_topology;
            for (auto&r : ranges) {
                seastar::thread::maybe_yield();
                if (ops) {
                    ops->check_abort();
                }
                auto end_token = r.end() ? r.end()->value() : dht::maximum_token();
                const auto new_eps = strat.calculate_natural_endpoints(end_token, temp).get();
                const auto& current_eps = current_replica_endpoints[r];
                std::unordered_set<locator::host_id> neighbors_set = new_eps.get_set();
                bool skip_this_range = false;
                auto new_owner = neighbors_set;
                for (const auto& node : current_eps) {
                    new_owner.erase(node);
                }
                if (new_eps.size() == 0) {
                    throw std::runtime_error(format("{}: keyspace={}, range={}, current_replica_endpoints={}, new_replica_endpoints={}, zero replica after the removal",
                            op, keyspace_name, r, current_eps, new_eps));
                }
                auto get_neighbors_set = [&, &keyspace_name = keyspace_name] (const std::vector<locator::host_id>& nodes) {
                    for (auto& node : nodes) {
                        if (topology.get_datacenter(node) == local_dc) {
                            return std::unordered_set<locator::host_id>{node};;
                        }
                    }
                    if (find_node_in_local_dc_only) {
                        throw std::runtime_error(format("{}: keyspace={}, range={}, current_replica_endpoints={}, new_replica_endpoints={}, can not find new node in local dc={}",
                                op, keyspace_name, r, current_eps, new_eps, local_dc));
                    } else {
                        return std::unordered_set<locator::host_id>{nodes.front()};
                    }
                };
                if (new_owner.size() == 1) {
                    // For example, with RF = 3 and 4 nodes n1, n2, n3, n4 in
                    // the cluster, n3 is removed, old_replicas = {n1, n2, n3},
                    // new_replicas = {n1, n2, n4}.
                    if (is_removenode) {
                        // For removenode operation, use new owner node to
                        // repair the data in case there is new owner node
                        // available. Nodes that are not the new owner of a
                        // range will ignore the range. There can be at most
                        // one new owner for each of the ranges. Note: The new
                        // owner is the node that does not own the range before
                        // but owns the range after the remove operation. It
                        // does not have to be the primary replica of the
                        // range.
                        // Choose the new owner node n4 to run repair to sync
                        // with all replicas.
                        skip_this_range = *new_owner.begin() != myhostid;
                        neighbors_set.insert(current_eps.begin(), current_eps.end());
                    } else {
                        // For decommission operation, the decommission node
                        // will repair all the ranges the leaving node is
                        // responsible for.
                        // Choose the decommission node n3 to run repair to
                        // sync with the new owner node n4.
                        neighbors_set = get_neighbors_set(std::vector<locator::host_id>{*new_owner.begin()});
                    }
                } else if (new_owner.size() == 0) {
                    // For example, with RF = 3 and 3 nodes n1, n2, n3 in the
                    // cluster, n3 is removed, old_replicas = {n1, n2, n3},
                    // new_replicas = {n1, n2}.
                    if (is_removenode) {
                        // For removenode operation, use the primary replica
                        // node to repair the data in case there is no new
                        // owner node available.
                        // Choose the primary replica node n1 to run repair to
                        // sync with all replicas.
                        skip_this_range = new_eps.front() != myhostid;
                        neighbors_set.insert(current_eps.begin(), current_eps.end());
                    } else {
                        // For decommission operation, the decommission node
                        // will repair all the ranges the leaving node is
                        // responsible for. We are losing data on n3, we have
                        // to sync with at least one of {n1, n2}, otherwise we
                        // might lose the only new replica on n3.
                        // Choose the decommission node n3 to run repair to
                        // sync with one of the replica nodes, e.g., n1, in the
                        // local DC.
                        neighbors_set = get_neighbors_set(new_eps | std::ranges::to<std::vector<locator::host_id>>());
                    }
                } else {
                    throw std::runtime_error(fmt::format("{}: keyspace={}, range={}, current_replica_endpoints={}, new_replica_endpoints={}, wrong number of new owner node={}",
                            op, keyspace_name, r, current_eps, new_eps, new_owner));
                }
                neighbors_set.erase(myhostid);
                neighbors_set.erase(leaving_node_id);
                // Remove nodes in ignore_nodes
                for (const auto& node : get_ignore_nodes()) {
                    neighbors_set.erase(node);
                }
                auto neighbors = neighbors_set |
                    std::views::filter([&local_dc, &topology] (const locator::host_id& node) {
                        return topology.get_datacenter(node) == local_dc;
                    }) |
                    std::ranges::to<std::vector>();

                if (skip_this_range) {
                    nr_ranges_skipped++;
                    rlogger.debug("{}: keyspace={}, range={}, current_replica_endpoints={}, new_replica_endpoints={}, neighbors={}, skipped",
                        op, keyspace_name, r, current_eps, new_eps, neighbors);
                } else {
                    std::vector<locator::host_id> mandatory_neighbors = is_removenode ? neighbors : std::vector<locator::host_id>{};
                    rlogger.info("{}: keyspace={}, range={}, current_replica_endpoints={}, new_replica_endpoints={}, neighbors={}, mandatory_neighbor={}",
                            op, keyspace_name, r, current_eps, new_eps, neighbors, mandatory_neighbors);
                    range_sources[r] = repair_neighbors(std::move(neighbors), std::move(mandatory_neighbors));
                    if (is_removenode) {
                        ranges_for_removenode.push_back(r);
                    }
                }
            }
            temp.clear_gently().get();
            if (reason == streaming::stream_reason::decommission) {
                container().invoke_on_all([nr_ranges_skipped, nr_tables] (repair_service& rs) {
                    rs.get_metrics().decommission_finished_ranges += nr_ranges_skipped * nr_tables;
                }).get();
            } else if (reason == streaming::stream_reason::removenode) {
                container().invoke_on_all([nr_ranges_skipped, nr_tables] (repair_service& rs) {
                    rs.get_metrics().removenode_finished_ranges += nr_ranges_skipped * nr_tables;
                }).get();
            }
            if (is_removenode) {
                ranges.swap(ranges_for_removenode);
            }
            auto nr_ranges_synced = ranges.size();
            sync_data_using_repair(keyspace_name, erm, std::move(ranges), std::move(range_sources), reason, ops, frozen_topology_guard).get();
            rlogger.info("{}: finished with keyspace={}, leaving_node={}, nr_ranges={}, nr_ranges_synced={}, nr_ranges_skipped={}",
                op, keyspace_name, leaving_node_id, nr_ranges_total, nr_ranges_synced * nr_tables, nr_ranges_skipped * nr_tables);
        }
        rlogger.info("{}: finished with keyspaces={}, leaving_node={}", op, ks_erms | std::views::keys, leaving_node_id);
    }).finally([this, reason] { return reset_node_ops_progress(reason); });
}

future<> repair_service::decommission_with_repair(locator::token_metadata_ptr tmptr, service::frozen_topology_guard frozen_topology_guard) {
    SCYLLA_ASSERT(this_shard_id() == 0);
    auto my_address = tmptr->get_topology().my_host_id();
    return do_decommission_removenode_with_repair(std::move(tmptr), my_address, {}, streaming::stream_reason::decommission, std::move(frozen_topology_guard));
}

future<> repair_service::removenode_with_repair(locator::token_metadata_ptr tmptr, locator::host_id leaving_node, shared_ptr<node_ops_info> ops, service::frozen_topology_guard frozen_topology_guard) {
    SCYLLA_ASSERT(this_shard_id() == 0);
    return do_decommission_removenode_with_repair(std::move(tmptr), std::move(leaving_node), std::move(ops), streaming::stream_reason::removenode, std::move(frozen_topology_guard)).then([this] {
        rlogger.debug("Triggering off-strategy compaction for all non-system tables on removenode completion");
        seastar::sharded<replica::database>& db = get_db();
        return db.invoke_on_all([](replica::database &db) {
            for (auto& table : db.get_non_system_column_families()) {
                table->trigger_offstrategy_compaction();
            }
        });
    });
}

future<> repair_service::do_rebuild_replace_with_repair(std::unordered_map<sstring, locator::static_effective_replication_map_ptr> ks_erms, locator::token_metadata_ptr tmptr, sstring op, utils::optional_param source_dc, streaming::stream_reason reason, service::frozen_topology_guard frozen_topology_guard, std::unordered_set<locator::host_id> ignore_nodes, locator::host_id replaced_node) {
    SCYLLA_ASSERT(this_shard_id() == 0);
    return seastar::async([this, ks_erms = std::move(ks_erms), tmptr = std::move(tmptr), source_dc = std::move(source_dc), op = std::move(op), reason, ignore_nodes = std::move(ignore_nodes), replaced_node, frozen_topology_guard = std::move(frozen_topology_guard)] () mutable {
        auto& db = get_db().local();
        const auto& topology = tmptr->get_topology();
        auto myid = tmptr->get_my_id();
        size_t nr_ranges_total = 0;
        for (const auto& [keyspace_name, erm] : ks_erms) {
            if (!db.has_keyspace(keyspace_name)) {
                continue;
            }
            auto& strat = erm->get_replication_strategy();
            // Okay to yield since tm is immutable
            dht::token_range_vector ranges = strat.get_ranges(myid, tmptr).get();
            auto nr_tables = get_nr_tables(db, keyspace_name);
            nr_ranges_total += ranges.size() * nr_tables;

        }
        if (reason == streaming::stream_reason::rebuild) {
            container().invoke_on_all([nr_ranges_total] (repair_service& rs) {
                rs.get_metrics().rebuild_finished_ranges = 0;
                rs.get_metrics().rebuild_total_ranges = nr_ranges_total;
            }).get();
        } else if (reason == streaming::stream_reason::replace) {
            container().invoke_on_all([nr_ranges_total] (repair_service& rs) {
                rs.get_metrics().replace_finished_ranges = 0;
                rs.get_metrics().replace_total_ranges = nr_ranges_total;
            }).get();
        } else {
            on_internal_error(rlogger, format("do_rebuild_replace_with_repair: unsupported reason={}", reason));
        }
        std::unordered_set<locator::host_id> all_live_nodes;
        std::unordered_map<sstring, std::unordered_set<locator::host_id>> live_nodes_per_dc;
        std::unordered_map<sstring, size_t> lost_nodes_per_dc;
        topology.for_each_node([&] (const locator::node& node) {
            const auto& host_id = node.host_id();
            const auto& dc = node.dc_rack().dc;
            if (node.is_this_node()) {
                // Count the rebuilt node as lost.
                // For replace, we count the replaced_node below.
                if (reason == streaming::stream_reason::rebuild) {
                    lost_nodes_per_dc[dc]++;
                }
            } else if (host_id == replaced_node || ignore_nodes.contains(host_id)) {
                lost_nodes_per_dc[dc]++;
            } else {
                all_live_nodes.insert(host_id);
                live_nodes_per_dc[dc].insert(host_id);
            }
        });
        // Sanity check
        auto mydc = topology.get_datacenter();
        if (!lost_nodes_per_dc[mydc]) {
            rlogger.warn("Expected at least 1 lost nodes in my dc={}: lost_nodes_per_dc={} live_nodes_per_dc={}", mydc, lost_nodes_per_dc, live_nodes_per_dc);
        }
        rlogger.debug("live_nodes_per_dc={}", live_nodes_per_dc);
        rlogger.debug("lost_nodes_per_dc={}", lost_nodes_per_dc);
        if (source_dc) {
            if (!topology.get_datacenters().contains(*source_dc)) {
                throw std::runtime_error(fmt::format("{}: Could not find source_dc={} in datacenters={}", op, *source_dc, topology.get_datacenters()));
            }
            if (topology.get_datacenters().size() == 1) {
                rlogger.info("{}: source_dc={} ignored since the cluster has a single datacenter", op, *source_dc);
                source_dc.reset();
            }
        }
        rlogger.info("{}: started with keyspaces={}, source_dc={}, nr_ranges_total={}, ignore_nodes={} replaced_node={}", op, ks_erms | std::views::keys, source_dc, nr_ranges_total, ignore_nodes, replaced_node);
        for (const auto& [keyspace_name, erm] : ks_erms) {
            size_t nr_ranges_skipped = 0;
            if (!db.has_keyspace(keyspace_name)) {
                rlogger.info("{}: keyspace={} does not exist any more, ignoring it", op, keyspace_name);
                continue;
            }
            auto& strat = erm->get_replication_strategy();
            dht::token_range_vector ranges = strat.get_ranges(myid, *tmptr).get();
            std::unordered_map<dht::token_range, repair_neighbors> range_sources;
            auto nr_tables = get_nr_tables(db, keyspace_name);
            sstring source_dc_for_keyspace;
            // Allow repairing in the source_dc only if there are enough replicas remaining
            if (source_dc) {
                switch (strat.get_type()) {
                case locator::replication_strategy_type::network_topology: {
                    const auto& nt_strat = dynamic_cast<const locator::network_topology_strategy&>(strat);
                    size_t rf = nt_strat.get_replication_factor(*source_dc);
                    auto lost = lost_nodes_per_dc[*source_dc];
                    source_dc_for_keyspace = *source_dc;

                    auto find_alternative_datacenter = [&] {
                        std::vector<sstring> dcs;
                        dcs.reserve(live_nodes_per_dc.size());
                        std::ranges::copy_if(topology.get_datacenters(), std::back_inserter(dcs), [&] (const auto& dc) {
                            return dc != *source_dc && !lost_nodes_per_dc[dc];
                        });
                        if (!dcs.empty()) {
                            std::uniform_int_distribution<int> dist(0, dcs.size() - 1);
                            return dcs[dist(_random_engine)];
                        }
                        return sstring();
                    };

                    // See if it is safe to rebuild/replace from the source_dc.
                    // We identify two cases:
                    // 1. lost > 1: the datacenter has lost additional nodes other than the one being rebuilt/replaced.
                    //    In this case we may have lost data that may be present in other DCs but no longer in the source_dc,
                    //    due to insufficient consistency_level on write (e.g. CL=1), or too small replication factor.
                    // 2. lost == 1 && rf <= 1: if we lost even a single node in the source_dc, tokens it owned with RF=1 will be lost,
                    //    so we need to rebuild/replace from another dc.
                    //
                    // Note that if lost==1 and rf > 1, we would still use the source_dc.
                    // This could miss data written successfully only to a single node with CL=ONE,
                    // requiring cluster-wide repair or repair from an alternative dc.
                    if (lost > 1 || (lost == 1 && rf <= 1)) {
                        auto msg = format("{}: it is unsafe to use source_dc={} to rebuild/replace keyspace={} since it lost {} nodes, rf={}", op, source_dc, keyspace_name, lost, rf);
                        if (source_dc.force()) {
                            rlogger.warn("{}: using source_dc anyway according to the force option", msg);
                        } else if (source_dc.user_provided()) {
                            auto alt_dc = find_alternative_datacenter();
                            if (!alt_dc.empty()) {
                                throw std::runtime_error(format("{}: It is advised to select another datacenter (e.g. {}) that has lost no nodes, or omit the source_dc option to allow using all DCs in the cluster. Or, use the --force option to enforce using source_dc={}", msg, alt_dc, source_dc));
                            } else {
                                throw std::runtime_error(format("{}: found no alternative datacenter: omit the source_dc option to allow using all DCs in the cluster, or use the --force option to enforce source_dc={}", msg, source_dc));
                            }
                        } else {
                            auto alt_dc = find_alternative_datacenter();
                            if (!alt_dc.empty()) {
                                // Use alt_dc instead if source_dc_for_keyspace
                                source_dc_for_keyspace = alt_dc;
                                rlogger.warn("{}: will use alternative dc={} instead", msg, alt_dc);
                            } else {
                                rlogger.warn("{}: found no alternative datacenter, falling back to sync data using all replicas", msg);
                                source_dc_for_keyspace = "";
                            }
                        }
                    }
                    break;
                }
                case locator::replication_strategy_type::everywhere_topology:
                    // If source_dc_live_nodes is not empty, we can use any remaining nodes
                    if (live_nodes_per_dc.contains(*source_dc)) {
                        source_dc_for_keyspace = *source_dc;
                    } else {
                        source_dc_for_keyspace = "";
                    }
                    break;
                case locator::replication_strategy_type::simple:
                    // With simple strategy, we have no assurance that source_dc will contain
                    // another replica for all token ranges.
                    source_dc_for_keyspace = "";
                    break;
                default:
                    break;
                }
            }
            if (!source_dc_for_keyspace.empty() && !live_nodes_per_dc.contains(source_dc_for_keyspace)) {
                on_internal_error(rlogger, fmt::format("do_rebuild_replace_with_repair: cannot find source_dc_for_keyspace={} in live_nodes_per_dc={}", source_dc_for_keyspace, live_nodes_per_dc));
            }
            const auto& sync_nodes = source_dc_for_keyspace.empty() ? all_live_nodes : live_nodes_per_dc.at(source_dc_for_keyspace);
            rlogger.info("{}: started with keyspace={}, nr_ranges={}, sync_nodes={}, ignore_nodes={} replaced_node={}", op, keyspace_name, ranges.size() * nr_tables, sync_nodes, ignore_nodes, replaced_node);
            for (auto it = ranges.begin(); it != ranges.end();) {
                auto& r = *it;
                seastar::thread::maybe_yield();
                auto end_token = r.end() ? r.end()->value() : dht::maximum_token();
                auto natural_eps = strat.calculate_natural_endpoints(end_token, *tmptr).get();
                auto neighbors = natural_eps |
                    std::views::filter([&] (const auto& node) {
                        if (topology.is_me(node)) {
                            return false;
                        }
                        return sync_nodes.contains(node);
                    }) | std::views::transform([&topology] (const auto& node) {
                        const auto& n = topology.get_node(node);
                        return n.host_id();
                    }) | std::ranges::to<std::vector>();
                rlogger.debug("{}: keyspace={}, range={}, natural_enpoints={}, neighbors={}", op, keyspace_name, r, natural_eps, neighbors);
                if (!neighbors.empty()) {
                    range_sources[r] = repair_neighbors(std::move(neighbors));
                    ++it;
                } else {
                    // Skip the range with zero neighbors
                    it = ranges.erase(it);
                    nr_ranges_skipped++;
                }
            }
            if (reason == streaming::stream_reason::rebuild) {
                container().invoke_on_all([nr_ranges_skipped, nr_tables] (repair_service& rs) {
                    rs.get_metrics().rebuild_finished_ranges += nr_ranges_skipped * nr_tables;
                }).get();
            } else if (reason == streaming::stream_reason::replace) {
                container().invoke_on_all([nr_ranges_skipped, nr_tables] (repair_service& rs) {
                    rs.get_metrics().replace_finished_ranges += nr_ranges_skipped * nr_tables;
                }).get();
            }
            auto nr_ranges = ranges.size();
            sync_data_using_repair(keyspace_name, erm, std::move(ranges), std::move(range_sources), reason, nullptr, frozen_topology_guard).get();
            rlogger.info("{}: finished with keyspace={}, source_dc={}, nr_ranges={}", op, keyspace_name, source_dc_for_keyspace, nr_ranges * nr_tables);
        }
        rlogger.info("{}: finished with keyspaces={}, source_dc={}", op, ks_erms | std::views::keys, source_dc);
    });
}

future<> repair_service::rebuild_with_repair(std::unordered_map<sstring, locator::static_effective_replication_map_ptr> ks_erms, locator::token_metadata_ptr tmptr, utils::optional_param source_dc, service::frozen_topology_guard frozen_topology_guard) {
    SCYLLA_ASSERT(this_shard_id() == 0);
    auto op = sstring("rebuild_with_repair");
    const auto& topology = tmptr->get_topology();
    if (!source_dc) {
        source_dc = utils::optional_param(topology.get_datacenter());
    }
    auto reason = streaming::stream_reason::rebuild;
    rlogger.info("{}: this-node={} source_dc={}", op, *topology.this_node(), source_dc);
    co_await do_rebuild_replace_with_repair(std::move(ks_erms), std::move(tmptr), std::move(op), std::move(source_dc), reason, frozen_topology_guard).finally([this, reason] { return reset_node_ops_progress(reason);});
    co_await get_db().invoke_on_all([](replica::database& db) {
        for (auto& t : db.get_non_system_column_families()) {
            t->trigger_offstrategy_compaction();
        }
    });
}

future<> repair_service::replace_with_repair(std::unordered_map<sstring, locator::static_effective_replication_map_ptr> ks_erms, locator::token_metadata_ptr tmptr, std::unordered_set<dht::token> replacing_tokens, std::unordered_set<locator::host_id> ignore_nodes, locator::host_id replaced_node, service::frozen_topology_guard frozen_topology_guard) {
    SCYLLA_ASSERT(this_shard_id() == 0);
    auto cloned_tm = co_await tmptr->clone_async();
    auto op = sstring("replace_with_repair");
    auto& topology = tmptr->get_topology();
    auto myloc = topology.get_location();
    auto reason = streaming::stream_reason::replace;
    // update a cloned version of tmptr
    // no need to set the original version
    auto cloned_tmptr = _db.local().get_shared_token_metadata().make_token_metadata_ptr(std::move(cloned_tm));
    cloned_tmptr->update_topology(tmptr->get_my_id(), myloc, locator::node::state::replacing);
    co_await cloned_tmptr->update_normal_tokens(replacing_tokens, tmptr->get_my_id());
    auto source_dc = utils::optional_param(myloc.dc);
    rlogger.info("{}: this-node={} ignore_nodes={} source_dc={}", op, *topology.this_node(), ignore_nodes, source_dc);
    co_await do_rebuild_replace_with_repair(std::move(ks_erms), std::move(cloned_tmptr), std::move(op), std::move(source_dc), reason, frozen_topology_guard, std::move(ignore_nodes), replaced_node).finally([this, reason] { return reset_node_ops_progress(reason); });
}

// It is called by the repair_tablet rpc verb to repair the given tablet
future<gc_clock::time_point> repair_service::repair_tablet(gms::gossip_address_map& addr_map, locator::tablet_metadata_guard& guard, locator::global_tablet_id gid, tasks::task_info global_tablet_repair_task_info, service::frozen_topology_guard topo_guard, std::optional<locator::tablet_replica_set> rebuild_replicas, locator::tablet_transition_stage stage, service::tablet_repair_flush_info flush) {
    if (is_disabled()) {
        co_return coroutine::return_exception(std::runtime_error("Repair service is disabled. No repairs will be started until it's re-enabled"));
    }

    auto id = _repair_module->new_repair_uniq_id();
    rlogger.debug("repair[{}]: Starting tablet repair global_tablet_id={}", id.uuid(), gid);
    auto& db = get_db().local();
    auto table_id = gid.table;
    auto tablet_id = gid.tablet;

    auto t = db.get_tables_metadata().get_table_if_exists(table_id);
    if (!t) {
        co_return gc_clock::now();
    }
    auto& tmap = guard.get_tablet_map();
    auto s = t->schema();
    auto keyspace_name = s->ks_name();
    auto table_name = s->cf_name();
    std::vector<sstring> table_names = {table_name};
    auto myhostid = guard.get_token_metadata()->get_my_id();

    auto range = tmap.get_token_range(tablet_id);
    auto& info = tmap.get_tablet_info(tablet_id);
    auto replicas = rebuild_replicas.value_or(info.replicas);
    std::vector<locator::host_id> nodes;
    std::vector<shard_id> shards;
    std::optional<shard_id> master_shard_id;
    auto& topology = guard.get_token_metadata()->get_topology();
    // The repair request in repair_task_info applies only to the repair stage, not to rebuild_repair or restore_repair.
    auto* repair_request = stage == locator::tablet_transition_stage::repair ? info.repair_task_info.get() : nullptr;
    auto hosts_filter = repair_request ? repair_request->repair_hosts_filter : std::unordered_set<locator::host_id>{};
    auto dcs_filter = repair_request ? repair_request->repair_dcs_filter : std::unordered_set<sstring>{};
    auto incremental_mode = repair_request ? repair_request->repair_incremental_mode : locator::tablet_repair_incremental_mode::disabled;
    bool restore_repair = stage == locator::tablet_transition_stage::restore_repair;
    // Read now: the tablet map is not guaranteed to stay alive across the repair.
    bool is_user_request = repair_request && repair_request->is_user_repair_request();
    auto current_repair_time = gc_clock::from_time_t(db_clock::to_time_t(info.repair_time));
    for (auto& r : replicas) {
        auto shard = r.shard;
        if (r.host != myhostid) {
            if (repair_request && (!hosts_filter.empty() || !dcs_filter.empty())) {
                auto dc = topology.get_datacenter(r.host);
                if (!repair_request->selected_by_filters(r, topology)) {
                    rlogger.debug("repair[{}]: Check node={} from dc={} hosts_filter={} dcs_filter={} skipped",
                        id.uuid(), r.host, dc, hosts_filter, dcs_filter);
                    continue;
                } else {
                    rlogger.debug("repair[{}]: Check node={} from dc={} hosts_filter={} dcs_filter={} ok",
                        id.uuid(), r.host, dc, hosts_filter, dcs_filter);
                }
            }
            nodes.push_back(r.host);
            shards.push_back(shard);
        } else {
            master_shard_id = r.shard;
        }
    }

    // Single-replica tablet (e.g. RF=1): there is nothing to synchronize, but
    // hints and batchlog still have to be flushed, so the returned flush time can
    // be recorded as the tablet's repair time, allowing repair-mode tombstone gc
    // to purge tombstones written before the flush. In incremental mode the
    // tablet's sstables are promoted to repaired too, as a row-level repair does:
    // a compaction of the repaired set checks only the repaired sstables for data
    // a tombstone shadows, which is safe only if everything delivered up to the
    // flush is repaired before the repair time is committed.
    const bool single_replica = !rebuild_replicas && replicas.size() == 1 && master_shard_id && hosts_filter.empty() && dcs_filter.empty();

    if (!single_replica && (nodes.empty() || !master_shard_id)) {
        rlogger.info("repair[{}]: Skipped tablet repair for table={}.{} range={} replicas={} global_tablet_id={} hosts_filter={} dcs_filter={}",
                id.uuid(), keyspace_name, table_name, range, replicas, gid, hosts_filter, dcs_filter);
        auto flush_time = gc_clock::time_point();
        co_return flush_time;
    }

    std::vector<tablet_repair_task_meta> task_metas;
    auto ranges_parallelism = std::nullopt;
    auto start = std::chrono::steady_clock::now();
    bool sched_by_scheduler = true;
    tablet_repair_sched_info sched_info{sched_by_scheduler, stage == locator::tablet_transition_stage::rebuild_repair, incremental_mode};
    if (!single_replica) {
        task_metas.push_back(tablet_repair_task_meta{keyspace_name, table_name, table_id, *master_shard_id, range, repair_neighbors(nodes, shards), replicas});
    }

    gc_clock::time_point flush_time = gc_clock::time_point();
    bool should_flush_and_flush_failed = false;
    // An auto repair is background work, not a user task: its repair task is
    // internal, so the default task listing (which Scylla Manager checks
    // before starting a repair) does not show it, and it is dropped once done.
    bool auto_repair = stage == locator::tablet_transition_stage::repair
            && info.repair_task_info
            && info.repair_task_info->request_type == locator::tablet_task_type::auto_repair;
    tasks::task_manager::task_builder task_builder{_repair_module, format("{}", streaming::stream_reason::repair), id.uuid()};
    task_builder.set_sequence_number(id.id)
                .set_scope("keyspace")
                .set_progress_units("ranges")
                .set_keyspace(keyspace_name)
                .set_parent_info(global_tablet_repair_task_info)
                .set_is_abortable(tasks::is_abortable::yes)
                .set_is_internal(tasks::is_internal(auto_repair || restore_repair))
                .set_is_user_task(tasks::is_user_task(!auto_repair && !restore_repair))
                .set_workload_fn([metas_size = task_metas.empty() ? 1 : task_metas.size()] () { return make_ready_future<std::optional<double>>(metas_size); });
    auto task = co_await std::move(task_builder).build([module = _repair_module, id, gid, keyspace_name, table_names, metas = std::move(task_metas), ranges_parallelism, &flush_time, &should_flush_and_flush_failed, &topo_guard, sched_info = std::move(sched_info), flush,
            single_replica, range, shard = master_shard_id.value_or(0), sstables_repaired_at = info.sstables_repaired_at, incremental_mode] (tasks::task_manager::task::impl& self) mutable -> future<> {
        auto& rs = module->get_repair_service();
        tablet_repair_result res;
        if (single_replica) {
            res = co_await rs.repair_single_replica_tablet(id, gid, std::move(keyspace_name), std::move(table_names), range, shard, sstables_repaired_at, incremental_mode, topo_guard, flush);
        } else {
            res = co_await rs.run_tablet_repair(std::move(keyspace_name), std::move(table_names), std::move(metas), std::move(ranges_parallelism), topo_guard, flush, std::move(sched_info), streaming::stream_reason::repair, self.info(), id);
        }
        flush_time = res.flush_time;
        should_flush_and_flush_failed = res.should_flush_and_flush_failed;
    });
    co_await task->done();

    if (should_flush_and_flush_failed) {
        // The tablet was synced, but without the flush there is no repair time to record.
        //
        // A user request is done nevertheless: failing it would only make the coordinator
        // sync the tablet again and again, for as long as the flush keeps failing. Return
        // the repair time the tablet already has, the coordinator records what we return.
        //
        // An auto repair is there to advance the repair time, so it did not do its job.
        // Finishing it would also make the tablet due for repair again right away, without
        // the delay the scheduler applies before it retries a failed repair.
        if (!is_user_request) {
            throw std::runtime_error(fmt::format("Flush is needed for repair {} with parent {}, but failed", task->id(), task->get_parent_id()));
        }
        rlogger.warn("repair[{}]: Finished tablet repair for table={}.{} range={} global_tablet_id={} without flushing hints and batchlog: "
                "the tablet is synced but its repair time stays at {}, so tombstone gc does not advance",
                id.uuid(), keyspace_name, table_name, range, gid, current_repair_time);
        co_return current_repair_time;
    }

    auto delay = utils::get_local_injector().inject_parameter<uint32_t>("tablet_repair_add_delay_in_ms");
    if (delay) {
        rlogger.debug("Execute tablet_repair_add_delay_in_ms={}", *delay);
        co_await seastar::sleep(std::chrono::milliseconds(*delay));
    }
    auto duration = std::chrono::duration<float>(std::chrono::steady_clock::now()- start);
    rlogger.info("repair[{}]: Finished tablet repair for table={}.{} range={} duration={} replicas={} global_tablet_id={} flush_time={}",
            id.uuid(), keyspace_name, table_name, range, duration, replicas, gid, flush_time);
    co_return flush_time;
}

// The repair of a tablet with a single replica, see repair_tablet(). Runs
// through the repair module like run_tablet_repair(), so that it is waited for
// on shutdown and can be aborted.
future<repair_service::tablet_repair_result> repair_service::repair_single_replica_tablet(repair_uniq_id id, locator::global_tablet_id gid,
        sstring keyspace, std::vector<sstring> tables, dht::token_range range, shard_id shard, int64_t sstables_repaired_at,
        locator::tablet_repair_incremental_mode incremental_mode, service::frozen_topology_guard topo_guard,
        service::tablet_repair_flush_info flush) {
    tablet_repair_result res{};
    rlogger.debug("repair[{}]: Repair single-replica tablet {} keyspace={} tables={} status=started", id.uuid(), gid, keyspace, tables);
    co_await _repair_module->run(id, [&] {
        // This runs inside a seastar thread
        auto check_aborted = [&] {
            if (_repair_module->is_aborted(id.uuid(), this_shard_id()).get()) {
                throw abort_requested_exception();
            }
        };
        bool flushed = false;
        switch (flush.mode) {
        case service::tablet_repair_flush_mode::flush: {
            auto r = flush_hints(id, keyspace, tables, {}, _repair_module->abort_source(), true).get();
            flushed = r.flushed;
            res.flush_time = r.flush_time;
            break;
        }
        case service::tablet_repair_flush_mode::skip:
            // Nothing to record, like a skipped multi-replica repair.
            return;
        case service::tablet_repair_flush_mode::flushed:
            flushed = flush.time.has_value();
            res.flush_time = flush.time.value_or(gc_clock::time_point());
            break;
        default:
            on_internal_error(rlogger, fmt::format("Unknown tablet repair flush mode {}", static_cast<int>(flush.mode)));
        }
        // Without a flush there is no repair time to record, whatever the gc mode, see run_tablet_repair()
        res.should_flush_and_flush_failed = !flushed;
        if (res.should_flush_and_flush_failed) {
            return;
        }
        check_aborted();
        // Promoting the sstables takes the same cluster feature as the row-level incremental repair does.
        if (get_db().local().features().tablet_incremental_repair && incremental_mode != locator::tablet_repair_incremental_mode::disabled) {
            const bool full = incremental_mode == locator::tablet_repair_incremental_mode::full;
            container().invoke_on(shard, [gid, range, sstables_repaired_at, full, topo_guard] (repair_service& rs) {
                return rs.promote_single_replica_tablet_sstables(gid, range, sstables_repaired_at, full, topo_guard);
            }).get();
            check_aborted();
        }
    });
    co_return res;
}

future<repair_service::tablet_repair_result> repair_service::run_tablet_repair(
        sstring keyspace,
        std::vector<sstring> tables,
        std::vector<tablet_repair_task_meta> metas,
        std::optional<int> ranges_parallelism,
        service::frozen_topology_guard topo_guard,
        service::tablet_repair_flush_info flush,
        tablet_repair_sched_info sched_info,
        streaming::stream_reason reason,
        tasks::task_info parent_data,
        repair_uniq_id id) {
    gc_clock::time_point flush_time = gc_clock::time_point();
    bool should_flush_and_flush_failed = false;
    rlogger.debug("repair[{}]: Repair tablet for keyspace={} tables={} status=started", id.uuid(), keyspace, tables);
    auto f = co_await coroutine::as_future(_repair_module->run(id, [this, id, keyspace, &tables, &metas,  &ranges_parallelism, &flush_time, &should_flush_and_flush_failed, &topo_guard, &flush, &parent_data, &reason, &sched_info] () mutable {
        // This runs inside a seastar thread
        auto start_time = std::chrono::steady_clock::now();
        std::atomic<int> idx{1};

        // Start the off strategy updater
        std::unordered_set<locator::host_id> participants;
        std::unordered_set<table_id> table_ids;
        for (auto& meta : metas) {
            thread::maybe_yield();
            participants.insert(meta.neighbors.all.begin(), meta.neighbors.all.end());
            table_ids.insert(meta.tid);
        }
        abort_source as;
        auto off_strategy_updater = seastar::async([this, uuid = id.uuid().uuid(), &table_ids, &participants, &as] {
            auto tables = std::list<table_id>(table_ids.begin(), table_ids.end());
            auto req = node_ops_cmd_request(node_ops_cmd::repair_updater, node_ops_id{uuid}, {}, {}, {}, {}, std::move(tables));
            auto update_interval = std::chrono::seconds(30);
            while (!as.abort_requested()) {
                sleep_abortable(update_interval, as).get();
                parallel_for_each(participants, [this, uuid, &req] (locator::host_id node) {
                    return ser::node_ops_rpc_verbs::send_node_ops_cmd(&_messaging, node, req).then([uuid, node] (node_ops_cmd_response resp) {
                        rlogger.debug("repair[{}]: Got node_ops_cmd::repair_updater response from node={}", uuid, node);
                    }).handle_exception([uuid, node] (std::exception_ptr ep) {
                        rlogger.warn("repair[{}]: Failed to send node_ops_cmd::repair_updater to node={}", uuid, node);
                    });
                }).get();
            }
        });
        auto stop_off_strategy_updater = defer([uuid = id.uuid() , &off_strategy_updater, &as] () mutable noexcept {
            try {
                rlogger.info("repair[{}]: Started to shutdown off-strategy compaction updater", uuid);
                if (!as.abort_requested()) {
                    as.request_abort();
                }
                off_strategy_updater.get();
            } catch (const seastar::sleep_aborted& ignored) {
            } catch (...) {
                rlogger.warn("repair[{}]: Found error in off-strategy compaction updater: {:t}", uuid, std::current_exception());
            }
            rlogger.info("repair[{}]: Finished to shutdown off-strategy compaction updater", uuid);
        });

        auto cleanup_repair_range_history = defer([this, uuid = id.uuid()] () mutable noexcept {
            try {
                cleanup_history(tasks::task_id{uuid.uuid()}).get();
            } catch (...) {
                rlogger.warn("repair[{}]: Failed to cleanup history: {:t}", uuid, std::current_exception());
            }
        });

        auto parent_shard = this_shard_id();
        auto flush_time_tmp = flush_time;
        auto res = container().map_reduce0([&idx, id, metas = metas, parent_data, reason = reason, tables = tables, sched_info = sched_info, ranges_parallelism = ranges_parallelism, parent_shard, topo_guard = topo_guard, flush] (repair_service& rs) -> future<std::pair<gc_clock::time_point, bool>> {
            std::exception_ptr error;
            gc_clock::time_point shard_flush_time;
            bool flush_failed = false;
            for (auto& m : metas) {
                if (m.master_shard_id != this_shard_id()) {
                    continue;
                }
                auto nr = idx.fetch_add(1);
                rlogger.info("repair[{}] Repair {} out of {} tablets: table={}.{} range={} replicas={}",
                    id.uuid(), nr, metas.size(), m.keyspace_name, m.table_name, m.range, m.replicas);
                lw_shared_ptr<replica::table> t = rs._db.local().get_tables_metadata().get_table_if_exists(m.tid);
                if (!t) {
                    rlogger.debug("repair[{}] Table {}.{} does not exist anymore", id.uuid(), m.keyspace_name, m.table_name);
                    continue;
                }
                if (co_await rs.get_repair_module().is_aborted(id.uuid(), parent_shard)) {
                    throw abort_requested_exception();
                }

                // Tests hold this across topology operations; an expired wait aborts the node.
                co_await utils::get_local_injector().inject("repair_tablet_repair_task_impl_run",
                        utils::wait_for_message(5min, &rs.get_repair_module().abort_source()));

                std::unordered_map<dht::token_range, repair_neighbors> neighbors;
                neighbors[m.range] = m.neighbors;
                dht::token_range_vector ranges = {m.range};
                std::vector<table_id> table_ids = {m.tid};

                auto data_centers = std::vector<sstring>();
                auto hosts = std::vector<sstring>();
                std::unordered_set<locator::host_id> ignore_nodes;;
                bool hints_batchlog_flushed = false;
                bool needs_flush_before_repair = false;
                gc_clock::time_point flush_time;
                auto delay = utils::get_local_injector().inject_parameter<uint32_t>("repair_tablet_repair_task_delay");
                if (delay) {
                    rlogger.info("Execute repair_tablet_repair_task_delay={}", *delay);
                    co_await seastar::sleep(std::chrono::milliseconds(*delay));
                }
                switch (flush.mode) {
                case service::tablet_repair_flush_mode::flush: {
                    auto res = co_await rs.flush_hints(id, m.keyspace_name, tables, ignore_nodes, rs.get_repair_module().abort_source(), true);
                    needs_flush_before_repair = res.needed;
                    hints_batchlog_flushed = res.flushed;
                    flush_time = res.flush_time;
                    break;
                }
                case service::tablet_repair_flush_mode::skip:
                    break;
                case service::tablet_repair_flush_mode::flushed:
                    needs_flush_before_repair = true;
                    hints_batchlog_flushed = flush.time.has_value();
                    flush_time = flush.time.value_or(gc_clock::time_point());
                    break;
                default:
                    on_internal_error(rlogger, fmt::format("Unknown tablet repair flush mode {}", static_cast<int>(flush.mode)));
                }
                bool small_table_optimization = false;

                auto rstate = make_lw_shared<shard_repair_state>(rs,
                        m.keyspace_name, nullptr, std::move(ranges), std::move(table_ids), id, std::move(data_centers), std::move(hosts),
                        std::move(ignore_nodes), std::move(neighbors), reason, needs_flush_before_repair, hints_batchlog_flushed, small_table_optimization, ranges_parallelism, topo_guard, sched_info);
                auto task = co_await rs._repair_module->start_shard_repair_task(parent_data, std::move(rstate), flush_time);
                auto res = co_await coroutine::as_future(task->done());
                if (res.failed()) {
                    auto ep = res.get_exception();
                    sstring ignore_msg;
                    // Ignore the error if the keyspace and/or table were dropped
                    auto ignore = co_await streaming::table_sync_and_check(rs.get_db().local(), rs.get_migration_manager(), m.tid);
                    if (ignore) {
                        ignore_msg = format("{} does not exist any more, ignoring it, ",
                                rs.get_db().local().has_keyspace(m.keyspace_name) ? "table" : "keyspace");
                    }
                    rlogger.warn("repair[{}]: Repair tablet for table={}.{} range={} status=failed: {}{:t}",
                            id.uuid(), m.keyspace_name, m.table_name, m.range, ignore_msg, ep);
                    if (!ignore) {
                        error = std::move(ep);
                    }
                }
                shard_flush_time = shard_flush_time == gc_clock::time_point() ? flush_time : std::min(shard_flush_time, flush_time);
                // A tablet repair records its flush time as the repair time, whatever the gc mode
                // of the table: without a flush, there is no repair time to record.
                flush_failed = flush_failed || (flush.mode != service::tablet_repair_flush_mode::skip && !hints_batchlog_flushed);
            }
            if (error) {
                co_await coroutine::return_exception_ptr(std::move(error));
            }
            co_return std::make_pair(shard_flush_time, flush_failed);
        }, std::make_pair<gc_clock::time_point, bool>(std::move(flush_time_tmp), false), [] (const auto& p1, const auto& p2) {
            auto& [time1, failed1] = p1;
            auto& [time2, failed2] = p2;
            auto flush_time = time1 == gc_clock::time_point() ? time2 :
                             (time2 == gc_clock::time_point() ? time1 : std::min(time1, time2));
            auto failed = failed1 || failed2;
            return std::make_pair(flush_time, failed);
        }).get();
        flush_time = res.first;
        should_flush_and_flush_failed = res.second;
        auto duration = std::chrono::duration<float>(std::chrono::steady_clock::now() - start_time);
        rlogger.info("repair[{}]: Finished user-requested repair for tablet keyspace={} tables={} repair_id={} tablets_repaired={} duration={}",
                id.uuid(), keyspace, tables, id.id, metas.size(), duration);
    }));

    if (!f.failed()) {
        rlogger.debug("repair[{}]: Repair tablet for keyspace={} status=succeeded", id.uuid(), keyspace);
    } else {
        auto ep = f.get_exception();
        rlogger.warn("repair[{}]: Repair tablet for keyspace={} status=failed: {}", id.uuid(), keyspace,  ep);
        get_repair_module().check_in_shutdown();
        co_await coroutine::return_exception_ptr(std::move(ep));
    }
    co_return tablet_repair_result{flush_time, should_flush_and_flush_failed};
}

auto fmt::formatter<node_ops_cmd>::format(node_ops_cmd cmd, fmt::format_context& ctx) const
        -> decltype(ctx.out()) {
    std::string_view name;
    switch (cmd) {
        case node_ops_cmd::removenode_prepare:
            name = "removenode_prepare"; break;
        case node_ops_cmd::removenode_heartbeat:
            name = "removenode_heartbeat"; break;
        case node_ops_cmd::removenode_sync_data:
            name = "removenode_sync_data"; break;
        case node_ops_cmd::removenode_abort:
            name = "removenode_abort"; break;
        case node_ops_cmd::removenode_done:
            name = "removenode_done"; break;
        case node_ops_cmd::replace_prepare:
            name = "replace_prepare"; break;
        case node_ops_cmd::replace_prepare_mark_alive:
            name = "replace_prepare_mark_alive"; break;
        case node_ops_cmd::replace_prepare_pending_ranges:
            name = "replace_prepare_pending_ranges"; break;
        case node_ops_cmd::replace_heartbeat:
            name = "replace_heartbeat"; break;
        case node_ops_cmd::replace_abort:
            name = "replace_abort"; break;
        case node_ops_cmd::replace_done:
            name = "replace_done"; break;
        case node_ops_cmd::decommission_prepare:
            name = "decommission_prepare"; break;
        case node_ops_cmd::decommission_heartbeat:
            name = "decommission_heartbeat"; break;
        case node_ops_cmd::decommission_abort:
            name = "decommission_abort"; break;
        case node_ops_cmd::decommission_done:
            name = "decommission_done"; break;
        case node_ops_cmd::bootstrap_prepare:
            name = "bootstrap_prepare"; break;
        case node_ops_cmd::bootstrap_heartbeat:
            name = "bootstrap_heartbeat"; break;
        case node_ops_cmd::bootstrap_abort:
            name = "bootstrap_abort"; break;
        case node_ops_cmd::bootstrap_done:
            name = "bootstrap_done"; break;
        case node_ops_cmd::query_pending_ops:
            name = "query_pending_ops"; break;
        case node_ops_cmd::repair_updater:
            name = "repair_updater"; break;
        default:
            return fmt::format_to(ctx.out(), "unknown cmd ({})", fmt::underlying(cmd));
    }
    return fmt::format_to(ctx.out(), "{}", name);
}

auto fmt::formatter<node_ops_cmd_request>::format(const node_ops_cmd_request& req, fmt::format_context& ctx) const
        -> decltype(ctx.out()) {
    return  fmt::format_to(ctx.out(), "{}[{}]: ignore_nodes={}, leaving_nodes={}, replace_nodes={}, bootstrap_nodes={}, repair_tables={}",
            req.cmd, req.ops_uuid, req.ignore_nodes, req.leaving_nodes, req.replace_nodes, req.bootstrap_nodes, req.repair_tables);
}
