/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <expected>
#include <list>
#include <optional>
#include <stdexcept>
#include <string_view>
#include <unordered_map>
#include <unordered_set>

#include <seastar/core/abort_source.hh>
#include <seastar/core/condition-variable.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/metrics_registration.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/sstring.hh>

#include "alternator/export_types.hh"
#include "db_clock.hh"
#include "locator/host_id.hh"
#include "schema/schema_fwd.hh"
#include "seastarx.hh"
#include "utils/chunked_vector.hh"

namespace cql3 {
class query_processor;
}

namespace service {
class storage_proxy;
class raft_group0_client;
class migration_manager;
}
namespace netw { class messaging_service; }
namespace replica { class database; }
namespace gms { class gossiper; }
namespace db {
class snapshot_ctl;
class cluster_config_manager;
}

namespace alternator {

// The S3 endpoint of the exports. The configuration does not map buckets to endpoints, so an export
// needs exactly one S3 endpoint in object_storage_endpoints. Returns the reason if it is not so.
std::expected<sstring, sstring> export_s3_endpoint(replica::database& db);

// An Alternator export to S3 (ExportTableToPointInTime) is identified by a time UUID. In the
// ExportArn and in the S3 keys it is written the way DynamoDB writes export ids: the accept time
// in milliseconds since the epoch (14 digits), a dash and 8 hex digits, e.g.
// "01695353076000-06e2188f". The UUID is made of exactly these two parts, so it can be read back
// from the ARN.
export_id make_export_id(db_clock::time_point accepted_at);
sstring export_id_to_string(export_id export_id);
// Returns nullopt for a string of a different shape.
std::optional<export_id> export_id_from_string(std::string_view export_id);

// The values of export_entry::export_status. IN_PROGRESS, COMPLETED and FAILED are the ExportStatus
// values of DynamoDB. ABORTING is internal: the export fails, and its coordinator deletes its backup
// before it sets FAILED. DescribeExport shows it as IN_PROGRESS.
struct export_status {
    static constexpr std::string_view in_progress = "IN_PROGRESS";
    static constexpr std::string_view aborting = "ABORTING";
    static constexpr std::string_view completed = "COMPLETED";
    static constexpr std::string_view failed = "FAILED";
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

// An export, as a row of system.alternator_exports. A member that is not optional always has a value
// in the row. The value can be empty.
struct export_entry {
    // IN_PROGRESS or ABORTING: the export runs, or it cleans up after a failure.
    bool is_active() const {
        return export_status == alternator::export_status::in_progress || export_status == alternator::export_status::aborting;
    }
    // COMPLETED or FAILED.
    bool has_ended() const {
        return export_status == alternator::export_status::completed || export_status == alternator::export_status::failed;
    }
    // Ended, with a cleanup in S3 that did not complete yet.
    bool cleanup_pending() const {
        return has_ended() && phase == alternator::export_phase::cleanup;
    }

    alternator::export_id export_id;
    sstring export_arn;
    sstring client_token;
    // The parameters of the request, as JSON.
    sstring request;
    ::table_id table_id;
    // The request DC: the datacenter of the node that accepted the request. Only the nodes of
    // this datacenter take part in the export.
    sstring dc;
    // One of the values of struct export_status.
    sstring export_status;
    // One of the values of struct export_phase.
    sstring phase;
    // The node that coordinates the export.
    std::optional<locator::host_id> coordinator;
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
    sstring client_token;
    alternator::export_id export_id;
    // The parameters of the request that used the token, as JSON. A request with the same
    // token and other parameters is an error.
    sstring request;
};

// The key prefix of all S3 objects of an export: the S3Prefix of the request (empty if none),
// then "AWSDynamoDB/<export id>/", as DynamoDB does.
sstring export_s3_key_prefix(std::string_view s3_prefix, export_id export_id);

// The key prefix of the backup of an export in the backup bucket: the backup prefix of the
// configuration (empty if none), then the export id. Without a trailing '/'.
sstring export_backup_prefix(std::string_view backup_prefix, export_id export_id);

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
// cleanup in S3. An ended export is in the phase CLEANUP until its cleanup completes. The
// coordinator of the export runs a failed cleanup again.
// One node of the request DC coordinates each export: it runs the phases, and it sends the tablets
// to the shards. The exports are in group0 (system.alternator_exports), so a coordinator continues
// its exports after a restart.
//
// The service runs on every shard of every node, whether or not the node serves Alternator
// requests: any shard of the request DC converts tablets. The coordinators run on shard 0.
// The work runs in the export/import scheduling group, a maintenance group.
class export_service : public seastar::peering_sharded_service<export_service> {
public:
    // The outcome of accept().
    struct accept_result {
        // The export that has the ClientToken of the request: the new one, or an earlier one.
        alternator::export_id export_id;
        // The request of that export, as JSON.
        sstring request;
        // False if an earlier export has the ClientToken, and no export was started.
        bool created;
    };
    // Thrown by accept() when alternator_max_concurrent_exports exports are in progress.
    class limit_exceeded : public std::runtime_error {
    public:
        using std::runtime_error::runtime_error;
    };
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
    service::raft_group0_client& _group0_client;
    sharded<service::migration_manager>& _mm;
    abort_source _as;
    gate _gate;

    // A conversion of a tablet that runs on this shard.
    struct conversion {
        alternator::export_id export_id;
        abort_source as;
        // True from the start of the completion of the upload: the stop of the conversions waits for
        // the conversion and does not abort it.
        bool completing = false;
    };
    std::list<conversion> _conversions;
    // Each shard converts one tablet at a time, of all exports: a conversion holds a part of its
    // data file in memory.
    semaphore _conversion_slots{1};
    // Signaled when a conversion of this shard ends.
    condition_variable _conversion_ended;

    // Shard 0 only: the exports that this node coordinates.
    std::unordered_set<export_id> _coordinated;
    // Shard 0 only: the main loop. It starts the coordinators, deletes the snapshots
    // of the ended exports on this node, and runs the cleanup in S3 of the ended exports again.
    future<> _main_loop = make_ready_future<>();
    condition_variable _wakeup;
    // Shard 0 only: the ended exports whose snapshot on this node the main loop deleted since the
    // node started, while their rows exist.
    std::unordered_set<export_id> _snapshots_cleared;
    // A cleanup in S3 of an ended export that runs on this node, or that failed on this node.
    struct cleanup {
        bool running = false;
        // The rounds of the cleanup that failed one after the other, and the start of the last round.
        unsigned failed_rounds = 0;
        db_clock::time_point last_round;
    };
    // Shard 0 only: the cleanups in S3 that run, or that failed, on this node, by export id.
    std::unordered_map<export_id, cleanup> _cleanups;

    struct stats {
        uint64_t tablets_converted = 0;
        uint64_t conversion_failures = 0;
        uint64_t items_exported = 0;
        uint64_t bytes_exported = 0;
        // Shard 0 only.
        uint64_t exports_started = 0;
        uint64_t exports_completed = 0;
        uint64_t exports_failed = 0;
    } _stats;
    seastar::metrics::metric_groups _metrics;

    friend class export_coordinator;

public:
    export_service(sharded<service::storage_proxy>& proxy, cql3::query_processor& qp, sharded<db::snapshot_ctl>& snap_ctl,
            sharded<db::cluster_config_manager>& cluster_config, netw::messaging_service& ms, gms::gossiper& gossiper,
            service::raft_group0_client& group0_client, sharded<service::migration_manager>& mm);
    ~export_service();

    // Registers the RPC verbs, and starts the coordinators of the exports of this node. Called on
    // every shard.
    future<> start();
    future<> stop();

    // The reads return what this node applied of group0.
    future<std::optional<export_entry>> get_export(export_id export_id);
    future<utils::chunked_vector<export_entry>> get_exports();
    future<std::optional<export_client_token_entry>> get_client_token(const sstring& client_token);

    // The backup location of new exports, as this node stores the cluster configuration now: an
    // export request after ALTER CLUSTER on this node gets the new values.
    future<backup_config> get_backup_config();

    // Records the export `entry` in group0, with this node as its coordinator, unless an export with
    // the same ClientToken exists. Throws limit_exceeded when alternator_max_concurrent_exports
    // exports are in progress. An `entry` with the status FAILED records a failed export, and needs
    // no room under the limit. Runs on shard 0. `stop_as`, of shard 0, ends the wait for group0.
    future<accept_result> accept(export_entry entry, abort_source& stop_as);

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

private:
    // Deletes the local snapshot of an export, as the clear_snapshot_directory verb does. It searches only
    // the keyspace of the table, whose directory stays after a drop while it holds a snapshot. A table on
    // object storage has no local snapshot.
    future<> clear_snapshot(const export_entry& exp);
    // The verbs.
    future<std::optional<failure>> convert_tablet(export_id export_id, sstring snapshot_name, int64_t tablet_id,
            int64_t first_token, int64_t last_token, std::vector<sstring> racks);
    future<> stop_conversions(export_id export_id);
    // Runs a group0 command that changes the export `id` with `change`, which returns false if it
    // changes nothing. Returns whether the command was applied.
    future<bool> update_export(export_id id, std::string description, noncopyable_function<bool(export_entry&)> change);
    // alternator_export_keep_backup, as this node stores the cluster configuration now.
    future<bool> keep_backup();

    future<> main_loop();
    future<> run_main_loop_once();
    // Starts the coordinator of the export in the background, unless it runs.
    void start_coordinator(export_id export_id);
    future<> coordinate(export_id export_id);
    // Runs the cleanup in S3 of the failed export `exp` again in the background, unless it runs.
    void start_cleanup(const export_entry& exp);
};

} // namespace alternator
