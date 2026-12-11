/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "service/strong_consistency/table_metrics.hh"

#include <seastar/core/metrics.hh>
#include "service/raft/raft_metrics.hh"
#include "utils/histogram_metrics_helper.hh"

namespace service::strong_consistency {

namespace sm = seastar::metrics;

static const sm::label ks_label("ks");
static const sm::label cf_label("cf");
static const sm::label error_reason_label("reason");
static const sm::label read_type_label("read_type");
// Marks the node-aggregated per-table series, as replica/table.cc does.
static const sm::label_instance node_table_label("__per_table", "node");

// The number of log entries between two positions, zero if they crossed.
static uint64_t entries_between(raft::index_t from, raft::index_t to) {
    return to > from ? (to - from).value() : 0;
}

table_metrics::sample table_metrics::sweep() const {
    sample result;
    for (const auto* server : _servers) {
        const auto status = server->get_status();
        result.leaders += status.is_leader;
        result.in_memory_log_size += status.in_memory_log_size;
        result.log_memory_usage += status.log_memory_usage;
        result.full_logs += status.log_full;
        result.uncommitted_entries += entries_between(status.commit_idx, status.last_idx);
        result.unapplied_entries += entries_between(status.applied_idx, status.commit_idx);
        result.log_limiter_waiters += status.log_limiter_waiters;
        result.blocked.probe += status.blocked.probe;
        result.blocked.pipeline_full += status.blocked.pipeline_full;
        result.blocked.snapshot += status.blocked.snapshot;
        result.blocked.log_full += status.blocked.log_full;
    }
    return result;
}

table_metrics::table_metrics(const sstring& ks_name, const sstring& cf_name, reporting mode) {
    if (mode == reporting::none) {
        return;
    }
    raft_metrics_options options {
        .group_name = "strong_consistency_raft",
        .labels = {ks_label(ks_name), cf_label(cf_name)},
        .skip_when_empty = true,
    };
    if (mode == reporting::per_node) {
        options.labels.push_back(node_table_label);
        options.aggregate_labels.push_back(sm::shard_label);
    }
    register_raft_server_stats_metrics(_metrics, *_server_stats, options);
    register_raft_rpc_stats_metrics(_metrics, *_rpc_stats, options);
    register_table_gauges(options);
    register_lease_metrics(options);
    register_request_metrics(options);
    register_apply_metrics(options);
}

// The gauges of the table itself, summed over its servers by sweep().
void table_metrics::register_table_gauges(const raft_metrics_options& options) {
    const auto& labels = options.labels;
    const auto& aggregate = options.aggregate_labels;
    auto with_reason = [&labels] (const char* reason) {
        auto result = labels;
        result.push_back(raft_blocked_reason_label(reason));
        return result;
    };
    auto sampler = sm::make_collector([this] { return sweep(); });
    _metrics.add_group("strong_consistency_raft", {
        sm::make_gauge("leaders", sampler, &sample::leaders,
            sm::description("Number of tablet raft groups of the table led by this node"), labels).aggregate(aggregate),
        sm::make_gauge("in_memory_log_size", sampler, &sample::in_memory_log_size,
            sm::description("Number of entries in the in-memory part of the raft logs of the table"), labels).aggregate(aggregate),
        sm::make_gauge("log_memory_usage", sampler, &sample::log_memory_usage,
            sm::description("Bytes used by the in-memory part of the raft logs of the table"), labels).aggregate(aggregate),
        sm::make_gauge("full_logs", sampler, &sample::full_logs,
            sm::description("Number of raft logs of the table which have no room under max_follower_log_size for the next entry from the leader, so entries from it are being refused"), labels).aggregate(aggregate),
        sm::make_gauge("uncommitted_entries", sampler, &sample::uncommitted_entries,
            sm::description("Number of raft log entries of the table not committed yet"), labels).aggregate(aggregate),
        sm::make_gauge("unapplied_entries", sampler, &sample::unapplied_entries,
            sm::description("Number of committed raft log entries of the table not applied yet"), labels).aggregate(aggregate),
        sm::make_gauge("log_limiter_waiters", sampler, &sample::log_limiter_waiters,
            sm::description("Number of entries currently waiting for an in-memory raft log of the table to shrink below max_log_size"), labels).aggregate(aggregate),
        sm::make_gauge("blocked_followers", sampler, [] (const sample& s) { return s.blocked.probe; },
            sm::description("Number of followers the tablet raft group leaders cannot send entries to, the reason label can be probe (waiting for the reply to a probe of the follower's log), pipeline_full (the maximal number of append requests is in flight), snapshot (waiting for a snapshot transfer) or log_full (the follower reported that its log is full); followers the failure detector reports down are not counted"), with_reason("probe")).aggregate(aggregate),
        sm::make_gauge("blocked_followers", sampler, [] (const sample& s) { return s.blocked.pipeline_full; },
            sm::description("Number of followers the tablet raft group leaders cannot send entries to, the reason label can be probe (waiting for the reply to a probe of the follower's log), pipeline_full (the maximal number of append requests is in flight), snapshot (waiting for a snapshot transfer) or log_full (the follower reported that its log is full); followers the failure detector reports down are not counted"), with_reason("pipeline_full")).aggregate(aggregate),
        sm::make_gauge("blocked_followers", sampler, [] (const sample& s) { return s.blocked.snapshot; },
            sm::description("Number of followers the tablet raft group leaders cannot send entries to, the reason label can be probe (waiting for the reply to a probe of the follower's log), pipeline_full (the maximal number of append requests is in flight), snapshot (waiting for a snapshot transfer) or log_full (the follower reported that its log is full); followers the failure detector reports down are not counted"), with_reason("snapshot")).aggregate(aggregate),
        sm::make_gauge("blocked_followers", sampler, [] (const sample& s) { return s.blocked.log_full; },
            sm::description("Number of followers the tablet raft group leaders cannot send entries to, the reason label can be probe (waiting for the reply to a probe of the follower's log), pipeline_full (the maximal number of append requests is in flight), snapshot (waiting for a snapshot transfer) or log_full (the follower reported that its log is full); followers the failure detector reports down are not counted"), with_reason("log_full")).aggregate(aggregate),
    });
}

void table_metrics::register_lease_metrics(const raft_metrics_options& options) {
    const auto& labels = options.labels;
    const auto& aggregate = options.aggregate_labels;
    const auto& s = *_server_stats;
    _metrics.add_group("strong_consistency_raft", {
        sm::make_counter("lease_waits", s.lease_waits,
            sm::description("Number of leader changes in the tablet raft groups of the table after which the new leader on this node waited for the lease of the deposed leader to expire before committing"), labels)
            .aggregate(aggregate).set_skip_when_empty(),
        sm::make_counter("lease_wait_time_ms", [&s] { return std::chrono::duration_cast<std::chrono::milliseconds>(s.lease_wait_time).count(); },
            sm::description("Time new leaders on this node spent waiting for the lease of the deposed leader to expire before committing, summed over the tablet raft groups of the table, in milliseconds"), labels)
            .aggregate(aggregate).set_skip_when_empty(),
        sm::make_counter("lease_clock_unusable_ticks", s.lease_clock_unusable_ticks,
            sm::description("Number of raft ticks at which leases were enabled but the bounded clock was unusable, summed over the tablet raft groups of the table on this node, followers included; a leader holds no lease while its clock is unusable"), labels)
            .aggregate(aggregate).set_skip_when_empty(),
    });
}

// Like those of the other per-table metrics, the histograms are summed over the shards
// even when the rest is reported per shard.
void table_metrics::register_request_metrics(const raft_metrics_options& options) {
    const auto& labels = options.labels;
    const auto& aggregate = options.aggregate_labels;
    auto with = [&labels] (sm::label_instance label) {
        auto result = labels;
        result.push_back(std::move(label));
        return result;
    };
    const auto& s = *_request_stats;
    _metrics.add_group("strong_consistency_table", {
        sm::make_histogram("write_latency", [&s] { return to_metrics_histogram(s.write_latency); },
            sm::description("Latency of the strongly consistent writes that reached a raft group of the table on this node and ended there"), labels)
            .aggregate({sm::shard_label}).set_skip_when_empty(),
        sm::make_counter("write_errors", s.write_errors_timeout,
            sm::description("Number of strongly consistent writes that reached a raft group of the table on this node and failed there, the reason label can be timeout, status_unknown or other"),
            with(error_reason_label("timeout"))).aggregate(aggregate).set_skip_when_empty(),
        sm::make_counter("write_errors", s.write_errors_status_unknown,
            sm::description("Number of strongly consistent writes that reached a raft group of the table on this node and failed there, the reason label can be timeout, status_unknown or other"),
            with(error_reason_label("status_unknown"))).aggregate(aggregate).set_skip_when_empty(),
        sm::make_counter("write_errors", s.write_errors_other,
            sm::description("Number of strongly consistent writes that reached a raft group of the table on this node and failed there, the reason label can be timeout, status_unknown or other"),
            with(error_reason_label("other"))).aggregate(aggregate).set_skip_when_empty(),

        sm::make_histogram("read_latency", [&s] { return to_metrics_histogram(s.linearizable_read_latency); },
            sm::description("Latency of the strongly consistent reads that reached a raft group of the table on this node and ended there, the read_type label can be linearizable or non_linearizable"),
            with(read_type_label("linearizable"))).aggregate({sm::shard_label}).set_skip_when_empty(),
        sm::make_histogram("read_latency", [&s] { return to_metrics_histogram(s.non_linearizable_read_latency); },
            sm::description("Latency of the strongly consistent reads that reached a raft group of the table on this node and ended there, the read_type label can be linearizable or non_linearizable"),
            with(read_type_label("non_linearizable"))).aggregate({sm::shard_label}).set_skip_when_empty(),
        sm::make_counter("read_errors", s.read_errors_timeout,
            sm::description("Number of strongly consistent reads that reached a raft group of the table on this node and failed there, the reason label can be timeout or other"),
            with(error_reason_label("timeout"))).aggregate(aggregate).set_skip_when_empty(),
        sm::make_counter("read_errors", s.read_errors_other,
            sm::description("Number of strongly consistent reads that reached a raft group of the table on this node and failed there, the reason label can be timeout or other"),
            with(error_reason_label("other"))).aggregate(aggregate).set_skip_when_empty(),
    });
}

void table_metrics::register_apply_metrics(const raft_metrics_options& options) {
    const auto& labels = options.labels;
    const auto& s = *_apply_stats;
    _metrics.add_group("strong_consistency_state_machine", {
        sm::make_histogram("apply_latency", [&s] { return to_metrics_histogram(s.apply_latency); },
            sm::description("Time it took to apply a write from the raft log of the table to the replica on this node, including resolving the schema the write was made with"), labels)
            .aggregate({sm::shard_label}).set_skip_when_empty(),
        sm::make_counter("schema_barrier_waits", s.schema_barrier_waits,
            sm::description("Number of times applying the raft log entries of the table on this node waited for a group 0 read barrier, because they were written with a schema this node did not know yet"), labels)
            .aggregate(options.aggregate_labels).set_skip_when_empty(),
        sm::make_counter("snapshot_transfer_copies", s.snapshot_transfer_copies,
            sm::description("Number of snapshot transfers to this node that copied a whole tablet of the table from the snapshot's sender"), labels)
            .aggregate(options.aggregate_labels).set_skip_when_empty(),
        sm::make_counter("snapshot_transfer_skipped_copies", s.snapshot_transfer_skipped_copies,
            sm::description("Number of snapshot transfers to this node that skipped the copy of a tablet of the table, because an earlier copy already holds the snapshot's data"), labels)
            .aggregate(options.aggregate_labels).set_skip_when_empty(),
        sm::make_counter("snapshot_transfer_failures", s.snapshot_transfer_failures,
            sm::description("Number of snapshot transfers to this node for a tablet of the table that failed, not counting the ones aborted because the raft group stopped"), labels)
            .aggregate(options.aggregate_labels).set_skip_when_empty(),
        sm::make_counter("snapshot_transfer_busy_refusals", s.snapshot_transfer_busy_refusals,
            sm::description("Number of snapshot transfers to this node for a tablet of the table that were refused because every transfer slot of the shard was taken. The leader sends its latest snapshot on a later heartbeat"), labels)
            .aggregate(options.aggregate_labels).set_skip_when_empty(),
        sm::make_counter("snapshot_transfer_schema_barrier_waits", s.snapshot_transfer_schema_barrier_waits,
            sm::description("Number of group 0 read barriers this node waited for in a snapshot transfer of a tablet of the table, because the snapshot's sender had a different schema version than this node"), labels)
            .aggregate(options.aggregate_labels).set_skip_when_empty(),
    });
}

}
