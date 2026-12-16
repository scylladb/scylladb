/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <cstdint>
#include <expected>
#include <list>
#include <map>
#include <optional>
#include <string_view>
#include <unordered_set>

#include <fmt/format.h>
#include <seastar/core/abort_source.hh>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/loop.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/metrics_registration.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/sstring.hh>
#include <seastar/util/noncopyable_function.hh>

#include "alternator/export_types.hh"
#include "db_clock.hh"
#include "locator/host_id.hh"
#include "raft/raft.hh"
#include "schema/schema_fwd.hh"
#include "seastarx.hh"
#include "service/endpoint_lifecycle_subscriber.hh"

namespace cql3 {
class query_processor;
}

namespace service {
class storage_proxy;
class raft_group0;
class migration_manager;
struct topology_state_machine;
}
namespace raft { class server; }
namespace netw { class messaging_service; }
namespace replica { class database; }
namespace tasks { class task_manager; }
namespace gms { class gossiper; }
namespace db {
class snapshot_ctl;
class cluster_config_manager;
}

namespace alternator {

// The S3 endpoint of the exports. The configuration does not map buckets to endpoints, so an export
// needs exactly one S3 endpoint in object_storage_endpoints. Returns the reason if it is not so.
std::expected<sstring, sstring> export_s3_endpoint(replica::database& db);

// An Alternator export to S3 (ExportTableToPointInTime) is identified by a time UUID, which is
// also the id of its task in the task manager. In the ExportArn and in the S3 keys it is written
// the way DynamoDB writes export ids: the accept time in milliseconds since the epoch (14
// digits), a dash and 8 hex digits, e.g. "01695353076000-06e2188f". The UUID is made of exactly
// these two parts, so it can be read back from the ARN.
export_id make_export_id(db_clock::time_point accepted_at);
sstring export_id_to_string(export_id id);
// Returns nullopt for a string of a different shape.
std::optional<export_id> export_id_from_string(std::string_view export_id);

// The keyspace of the Alternator table `table_name`. Alternator keeps each table in a keyspace of its own.
sstring export_keyspace_name(std::string_view table_name);

// The status of an export. The table stores its name as text. in_progress, completed and failed are the ExportStatus
// values of DynamoDB. aborting is internal: the export fails, and the coordinator has its backup deleted before it sets
// failed. DescribeExport shows it as IN_PROGRESS.
enum class export_status {
    in_progress,
    aborting,
    completed,
    failed,
    // A name that this version does not know, for example of a newer version during an upgrade. Never written.
    unknown,
};
// The values of export_entry::phase: the phase of an export in progress. An ended export is in the
// phase CLEANUP while its cleanup in S3 did not complete: the deletion of its backup, and for a FAILED
// export also of its manifests. An ended export without a cleanup keeps its last phase, and the phase
// becomes empty when a cleanup completes.
struct export_phase {
    static constexpr std::string_view backup = "BACKUP";
    static constexpr std::string_view conversion = "CONVERSION";
    static constexpr std::string_view finalization = "FINALIZATION";
    static constexpr std::string_view cleanup = "CLEANUP";
};

std::string_view export_status_to_string(export_status status);
// Returns export_status::unknown for a name that this version does not know.
export_status export_status_from_string(std::string_view name);

// An export, as a row of system.alternator_exports. A member that is not optional always has a value
// in the row. The value can be empty.
struct export_entry {
    // The export runs, or it cleans up after a failure.
    bool is_active() const {
        return status == export_status::in_progress || status == export_status::aborting;
    }
    bool has_ended() const {
        return status == export_status::completed || status == export_status::failed;
    }
    // In progress, in the phase `p`.
    bool is_in_phase(std::string_view p) const {
        return status == export_status::in_progress && phase == p;
    }
    // Ended, with a cleanup in S3 that did not complete yet.
    bool cleanup_pending() const {
        return has_ended() && phase == export_phase::cleanup;
    }

    export_key key() const {
        return {table_name, id};
    }

    // The keyspace of the exported table.
    sstring keyspace_name() const {
        return export_keyspace_name(table_name);
    }

    // The key: the name of the exported table and the export id. Each ExportArn holds both.
    sstring table_name;
    // The id is also the id of the task of the export in the task manager.
    export_id id;
    sstring client_token;
    // The parameters of the request that Alternator supports, as JSON, without the ClientToken.
    // ExportTime is in milliseconds since the epoch, not in seconds.
    sstring request;
    ::table_id table_id;
    // The request DC: the datacenter of the node that accepted the request. Only the nodes of
    // this datacenter take part in the export.
    sstring dc;
    export_status status;
    // One of the values of struct export_phase.
    sstring phase;
    // The location of the backup: the values of the configuration options
    // alternator_export_backup_bucket and alternator_export_backup_prefix when the export was
    // accepted. For a table in object storage, the backup stays in place: backup_endpoint is the
    // endpoint of the table, and backup_bucket and backup_prefix are its bucket and prefix.
    sstring backup_bucket;
    sstring backup_prefix;
    // Empty unless the backup stays in place.
    sstring backup_endpoint;
    // The number of tablets of the snapshot. Set when the backup ends.
    std::optional<int32_t> tablet_count;
    // The ExportTime of the export.
    db_clock::time_point export_time;
    // The StartTime of the export.
    db_clock::time_point accepted_at;
    // The EndTime of the export: set when the finalization starts, or when the export fails.
    std::optional<db_clock::time_point> completed_at;
    // Set when the export completes.
    std::optional<sstring> export_manifest;
    std::optional<int64_t> item_count;
    std::optional<int64_t> billed_size_bytes;
    // Set when the export fails.
    std::optional<sstring> failure_code;
    std::optional<sstring> failure_message;
};

// The export that a ClientToken started, as a row of system.alternator_export_client_tokens.
struct export_client_token_entry {
    export_id id;
    // The request that used the token, as export_entry::request. A request with the same token
    // and other parameters is an error.
    sstring request;
};

// The part of an ExportArn between the ARN of the table and the export id.
inline constexpr std::string_view export_infix = "/export/";

// The ExportArn of the export: the ARN of its table, followed by `/export/<id>`.
sstring make_export_arn(const export_entry& exp);

// The key prefix of all S3 objects of an export: the S3Prefix of the request (empty if none),
// then "AWSDynamoDB/<export id>/", as DynamoDB does.
sstring export_s3_key_prefix(std::string_view s3_prefix, export_id export_id);

// The key prefix of the backup of an export in the backup bucket: the backup prefix of the
// configuration (empty if none), then the export id. Without a trailing '/'.
sstring export_backup_prefix(std::string_view backup_prefix, export_id export_id);

class export_task_module;

// Runs the exports to S3 of Alternator tables.
//
// The request DC of an export is the datacenter of the node that accepted the request. Only the
// nodes of the request DC take part in the export. An export has three phases:
//  - backup: the export takes a snapshot of the table in the request DC, and uploads it to the
//    backup bucket with the cluster backup code,
//  - conversion: the shards of the request DC convert the backed-up SSTables of each tablet of the
//    snapshot to one data file in the export bucket,
//  - finalization: the export writes the manifests, and completes.
// After its end, an export deletes its backup, and a FAILED export also its manifests. This is the
// cleanup in S3. An ended export is in the phase CLEANUP until its cleanup completes.
//
// The coordinator of the exports is a fiber of the topology coordinator, so it runs on the group0
// leader, in any datacenter. It moves each export from one phase to the next with group0 commands, and it
// sends the work to the nodes of the request DC by RPC: the tablets to their shards, and each other step
// to one node. It does no S3 request itself. The exports are in group0 (system.alternator_exports), so a
// new group0 leader continues them. Each command and each RPC of the coordinator has its Raft term as
// a fence: a former group0 leader changes nothing.
//
// The service runs on every shard of every node, whether or not the node serves Alternator
// requests: any shard of the request DC converts tablets. The coordinator and the other steps run on
// shard 0. The work runs in the export/import scheduling group, a maintenance group.
class export_service : public seastar::peering_sharded_service<export_service>, public service::endpoint_lifecycle_subscriber {
public:
    using failure = export_failure_info;
    // The backup location of new exports.
    struct backup_config {
        sstring bucket;
        sstring prefix;
    };

private:
    sharded<service::storage_proxy>& _proxy;
    cql3::query_processor& _qp;
    sharded<db::snapshot_ctl>& _snap_ctl;
    sharded<db::cluster_config_manager>& _cluster_config;
    netw::messaging_service& _ms;
    gms::gossiper& _gossiper;
    service::raft_group0& _group0;
    service::topology_state_machine& _topology_state_machine;
    service::endpoint_lifecycle_notifier& _lifecycle_notifier;
    sharded<service::migration_manager>& _mm;
    tasks::task_manager& _tm;
    shared_ptr<export_task_module> _task_module;
    abort_source _as;
    gate _gate;

    // The number of rows of system.alternator_exports, with the incomplete rows.
    future<int64_t> count_exports();

    // Work for an export that runs on this shard: a conversion of a tablet, or a step of the export.
    struct work {
        alternator::export_id export_id;
        abort_source as;
        bool stop_requested = false;
        // True while the work writes objects that S3 can complete also after an abort of the request: the
        // data file of a conversion, or the manifests. A stop then waits for the work and does not abort it.
        bool completing = false;

        explicit work(alternator::export_id id) : export_id(id) {}
        void stop() {
            stop_requested = true;
            if (!completing) {
                as.request_abort();
            }
        }
        void start_completion() {
            as.check();
            completing = true;
        }
        // The work can try the writes again, but not after a stop.
        void end_completion() {
            completing = false;
            if (stop_requested) {
                as.request_abort();
            }
        }
    };
    std::list<work> _conversions;
    // Each shard converts one tablet at a time, of all exports: a conversion holds a part of its
    // data file in memory.
    semaphore _conversion_slots{1};
    struct running_step : work {
        std::optional<shared_future<export_step_result>> result;

        using work::work;
    };
    // Shard 0 only: the steps that run on this node.
    std::map<std::pair<export_id, export_step>, running_step> _steps;
    // Signaled when a conversion or a step of this shard ends.
    condition_variable _work_ended;

    // Shard 0 only: signaled when a node comes up or goes down, and when the coordinator has a new state to check.
    condition_variable _event;
    // Shard 0 only: deletes the snapshots of the ended exports on this node.
    future<> _snapshot_cleaner = make_ready_future<>();

    struct stats {
        uint64_t tablets_converted = 0;
        uint64_t conversion_failures = 0;
        uint64_t conversions_stalled = 0;
        uint64_t items_exported = 0;
        uint64_t bytes_exported = 0;
        // Shard 0 only.
        uint64_t exports_started = 0;
        uint64_t exports_completed = 0;
        uint64_t exports_failed = 0;
    } _stats;
    seastar::metrics::metric_groups _metrics;

    friend class export_virtual_task;
    friend class export_worker;
    friend class export_run;
    friend class export_coordinator;

public:
    export_service(sharded<service::storage_proxy>& proxy, cql3::query_processor& qp, sharded<db::snapshot_ctl>& snap_ctl,
            sharded<db::cluster_config_manager>& cluster_config, netw::messaging_service& ms, gms::gossiper& gossiper,
            service::raft_group0& group0, service::topology_state_machine& topology_state_machine,
            service::endpoint_lifecycle_notifier& lifecycle_notifier, sharded<service::migration_manager>& mm, tasks::task_manager& tm);
    ~export_service();

    // Registers the RPC verbs, the task manager module and the coordinator. Called on every shard.
    future<> start();
    future<> stop();

    // Records the export `entry` in group0, and returns nullopt. If an earlier export has the ClientToken of `entry`,
    // records nothing, and returns the ClientToken row of that export. Fails with TableNotFoundException if the table
    // of `entry` was deleted, also if a new table has its name. Fails with LimitExceededException if the cluster has
    // 5000 exports, or if alternator_max_concurrent_exports exports are in progress. The second limit does not apply
    // to an `entry` that is already FAILED. The record of an export in progress starts it. Runs on shard 0. `stop_as`,
    // of shard 0, ends the wait for group0. At `deadline`, the wait fails with a raft_operation_timeout_error. Then
    // group0 can still record the export later. If other changes of group0 come first 10 times, fails with a
    // std::runtime_error.
    future<std::optional<export_client_token_entry>> accept(export_entry entry, abort_source& stop_as, lowres_clock::time_point deadline);

    // The reads return what this node applied of group0.
    future<std::optional<export_entry>> get_export(std::string_view table_name, export_id id);
    // Calls `f` for the exports of one table, from the latest start time to the earliest, until `f` returns
    // stop_iteration::yes. With `from`, starts at the start time of that export. Only one page of the read is
    // in memory.
    future<> for_each_export(std::string_view table_name, std::optional<export_id> from, noncopyable_function<stop_iteration(export_entry)> f);
    // Calls `f` for the exports of all tables, until `f` returns stop_iteration::yes. Only one page of the read
    // is in memory.
    future<> for_each_export(noncopyable_function<stop_iteration(export_entry)> f);
    // The export with the id `id`, of any table. The task manager knows an export only by its id, so
    // this function reads the exports of all tables.
    future<std::optional<export_entry>> find_export(export_id id);
    future<std::optional<export_client_token_entry>> get_client_token(std::string_view client_token);

    // The backup location of new exports, as this node stores the cluster configuration now: an
    // export request after ALTER CLUSTER on this node gets the new values.
    future<backup_config> get_backup_config();

    // Checks that this node can write to the export directory and to the backup location of the
    // export: lists the objects there, writes a probe object, reads its size, tags it in the export directory and
    // deletes it. Returns the failure of the export if S3 refuses a step, for example S3AccessDenied.
    // The request gives a short `limit`, so that a client does not wait for S3 long.
    // An abort of `as` ends the S3 requests.
    future<std::optional<failure>> check_locations(const export_entry& entry, abort_source& as,
            std::optional<std::chrono::seconds> limit = std::nullopt);

    // Writes the empty object `_started` to the export directory, as DynamoDB does. A failure is
    // logged: the finalization writes the object if it is missing.
    // An abort of `as` or the end of `limit` ends the S3 request.
    future<> write_started(const export_entry& entry, abort_source& as, std::chrono::seconds limit);

    // Starts the abort of an export in progress: the export ends as FAILED, with the failure code
    // ExportAborted. Does nothing if the export is already aborting. Throws tasks::task_not_abortable
    // if the export already ended.
    future<> abort(export_id export_id);

    virtual void on_up(const gms::inet_address& endpoint, locator::host_id host_id) override;
    virtual void on_down(const gms::inet_address& endpoint, locator::host_id host_id) override;

private:
    // Deletes the local snapshot of an export, as the clear_snapshot_directory verb does. It searches only
    // the keyspace of the table, whose directory stays after a drop while it holds a snapshot.
    future<> clear_snapshot(const export_key& key);
    // Refuses an RPC of a coordinator whose Raft term `term` is not the current one. The group0 read barrier
    // brings the term and the state of the exports on this node up to date.
    future<> check_term(raft::term_t term, abort_source& as);
    // The verbs.
    future<std::optional<failure>> convert_tablet(raft::term_t term, export_key key, sstring snapshot_name, int64_t tablet_id,
            int64_t first_token, int64_t last_token, std::vector<sstring> racks);
    future<export_step_result> run_step(raft::term_t term, export_key key, export_step step);
    future<> stop_work(export_id export_id, bool steps);
    // Runs the step of the export `exp` on this node.
    future<export_step_result> do_run_step(export_entry exp, export_step step, work& w);
    // Runs a group0 command that changes the export `id` of the table with `change`, which returns false
    // if it changes nothing. Returns whether the command was applied. An abort of `as` ends the wait for group0.
    future<bool> update_export(std::string_view table_name, export_id id, std::string description, abort_source& as,
            noncopyable_function<bool(export_entry&)> change);
    // alternator_export_keep_backup, as this node stores the cluster configuration now.
    future<bool> keep_backup();

    // Waits until each node that `get_nodes` returns is present. Calls `get_nodes` again for each check. If
    // one of the nodes is absent for failure_timeout(), throws an export_failure that names it. `what` names
    // the step that needs the nodes. Runs on shard 0.
    future<> wait_for_nodes(export_id id, noncopyable_function<future<std::unordered_set<locator::host_id>>()> get_nodes, std::string_view what,
            abort_source& as);
    // Waits for _event, for `deadline`, or for an abort of `as`, which it throws.
    future<> wait_for_event(std::optional<lowres_clock::time_point> deadline, abort_source& as);
    // The present nodes of the datacenter `dc`.
    std::vector<locator::host_id> present_nodes(const sstring& dc) const;
    // The nodes of the datacenter `dc` that are absent, but can come back: not the excluded ones.
    std::vector<locator::host_id> absent_nodes(const sstring& dc) const;

    // Coordinates the exports until `leader_as` or the service stops: the fiber of the topology coordinator.
    future<> coordinate(raft::server& raft, raft::term_t term, abort_source& leader_as);
    // A node that was absent at the end of an export still has its snapshot of the export. This fiber of
    // each node deletes the snapshots of the ended exports.
    future<> clear_ended_snapshots();
};

} // namespace alternator

template <>
struct fmt::formatter<alternator::export_status> : fmt::formatter<std::string_view> {
    auto format(alternator::export_status status, fmt::format_context& ctx) const {
        return fmt::formatter<std::string_view>::format(
                status == alternator::export_status::unknown ? "UNKNOWN" : alternator::export_status_to_string(status), ctx);
    }
};
