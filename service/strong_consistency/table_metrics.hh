/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <functional>
#include <unordered_set>
#include <seastar/core/metrics_registration.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/core/weak_ptr.hh>
#include "raft/server.hh"
#include "service/raft/raft_rpc.hh"
#include "service/strong_consistency/state_machine.hh"
#include "seastarx.hh"
#include "utils/estimated_histogram.hh"

namespace service { struct raft_metrics_options; }

namespace service::strong_consistency {

/// Latency and errors of the strongly consistent requests to one table on this shard.
struct table_request_stats {
    utils::time_estimated_histogram write_latency;
    uint64_t write_errors_timeout = 0;
    uint64_t write_errors_status_unknown = 0;
    uint64_t write_errors_other = 0;

    utils::time_estimated_histogram linearizable_read_latency;
    utils::time_estimated_histogram non_linearizable_read_latency;
    uint64_t read_errors_timeout = 0;
    uint64_t read_errors_other = 0;
};

/// Metrics of the strongly consistent tablets of one table on this shard. At most one
/// instance per keyspace and table name may exist at a time, or their series would collide.
class table_metrics : public seastar::weakly_referencable<table_metrics> {
public:
    enum class reporting { none, per_node, per_shard };

private:
    lw_shared_ptr<raft::server_stats> _server_stats = make_lw_shared<raft::server_stats>();
    lw_shared_ptr<raft_rpc::stats> _rpc_stats = make_lw_shared<raft_rpc::stats>();
    lw_shared_ptr<table_request_stats> _request_stats = make_lw_shared<table_request_stats>();
    lw_shared_ptr<state_machine_stats> _apply_stats = make_lw_shared<state_machine_stats>();
    std::unordered_set<const raft::server*> _servers;

    // What one sweep of _servers yields. All gauges of a scrape read the same
    // sweep, so the values they report are consistent with each other.
    struct sample {
        uint64_t leaders = 0;
        uint64_t in_memory_log_size = 0;
        uint64_t log_memory_usage = 0;
        uint64_t full_logs = 0;
        uint64_t uncommitted_entries = 0;
        uint64_t unapplied_entries = 0;
        uint64_t log_limiter_waiters = 0;
        raft::blocked_followers blocked;
    };
    sample sweep() const;

    // Unset while a set_reporting() switch hasn't completed, so that the next one re-registers.
    std::optional<reporting> _mode;

    // Destroyed first, so that no gauge is evaluated once _servers is gone.
    seastar::metrics::metric_groups _metrics;

    void register_table_gauges(const raft_metrics_options& options);
    void register_lease_metrics(const raft_metrics_options& options);
    void register_request_metrics(const raft_metrics_options& options);
    void register_apply_metrics(const raft_metrics_options& options);

    void register_all(const sstring& ks_name, const sstring& cf_name, reporting mode);

public:
    table_metrics(const sstring& ks_name, const sstring& cf_name, reporting mode);
    // The collector of the gauges captures `this`.
    table_metrics(const table_metrics&) = delete;
    table_metrics& operator=(const table_metrics&) = delete;

    // Re-registers the metrics if the mode changed. If it throws, the table has no metrics until
    // the next call.
    void set_reporting(const sstring& ks_name, const sstring& cf_name, reporting mode);

    // Shared with the raft servers, RPC modules and state machines of the tablets.
    lw_shared_ptr<raft::server_stats> server_stats() const { return _server_stats; }
    lw_shared_ptr<raft_rpc::stats> rpc_stats() const { return _rpc_stats; }
    lw_shared_ptr<state_machine_stats> apply_stats() const { return _apply_stats; }

    lw_shared_ptr<table_request_stats> request_stats() const { return _request_stats; }

    // A server must be removed before it is destroyed.
    void add_server(const raft::server& server) { _servers.insert(&server); }
    void remove_server(const raft::server& server) { _servers.erase(&server); }
};

}
