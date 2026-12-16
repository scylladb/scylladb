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

#include "db/system_keyspace.hh"
#include "db_clock.hh"
#include "locator/host_id.hh"
#include "seastarx.hh"
#include "utils/UUID.hh"

namespace service {
class storage_proxy;
class raft_group0_client;
class migration_manager;
}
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
sstring export_id_to_string(export_id export_id);
// Returns nullopt for a string of a different shape.
std::optional<export_id> export_id_from_string(std::string_view export_id);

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
//  - finalization: the export writes the manifests, and deletes the backup.
// When an export ends, it deletes its backup, and a FAILED export also its manifests. A COMPLETED
// export is in the phase CLEANUP until it deleted its backup, and a FAILED export if its cleanup
// failed. One node of the request DC runs a failed cleanup again.
// One node of the request DC coordinates each export: it runs the phases, and it sends the tablets
// to the shards. The exports are in group0 (system.alternator_exports), so another node of the
// request DC takes over an export whose coordinator is absent.
//
// The service runs on every shard of every node, whether or not the node serves Alternator
// requests: any shard of the request DC converts tablets. The coordinators run on shard 0.
// The work runs in the export/import scheduling group, a maintenance group.
class export_service : public seastar::peering_sharded_service<export_service> {
public:
    using export_entry = db::system_keyspace::alternator_export_entry;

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
    sharded<db::system_keyspace>& _sys_ks;
    sharded<db::snapshot_ctl>& _snap_ctl;
    sharded<db::cluster_config_manager>& _cluster_config;
    netw::messaging_service& _ms;
    gms::gossiper& _gossiper;
    service::raft_group0_client& _group0_client;
    sharded<service::migration_manager>& _mm;
    tasks::task_manager& _tm;
    shared_ptr<export_task_module> _task_module;
    abort_source _as;
    gate _gate;

    // A conversion of a tablet that runs on this shard.
    struct conversion {
        alternator::export_id export_id;
        int32_t generation;
        abort_source as;
    };
    std::list<conversion> _conversions;
    // Each shard converts one tablet at a time, of all exports: a conversion holds a part of its
    // data file in memory.
    semaphore _conversion_slots{1};
    // Signaled when a conversion of this shard ends.
    condition_variable _conversion_ended;

    // Shard 0 only: the exports that this node coordinates, by export id, with the generation of
    // the export at the time when this node became its coordinator.
    std::unordered_map<export_id, int32_t> _coordinated;
    // Shard 0 only: the main loop. It starts the coordinators, runs the watchdog, deletes the snapshots
    // of the ended exports on this node, and runs the cleanup in S3 of the ended exports again.
    future<> _main_loop = make_ready_future<>();
    condition_variable _wakeup;
    // Shard 0 only: since when the watchdog has seen each absent node absent.
    std::unordered_map<locator::host_id, db_clock::time_point> _absent_since;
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

    friend class export_virtual_task;
    friend class export_coordinator;

public:
    export_service(sharded<service::storage_proxy>& proxy, sharded<db::system_keyspace>& sys_ks, sharded<db::snapshot_ctl>& snap_ctl,
            sharded<db::cluster_config_manager>& cluster_config, netw::messaging_service& ms, gms::gossiper& gossiper,
            service::raft_group0_client& group0_client, sharded<service::migration_manager>& mm, tasks::task_manager& tm);
    ~export_service();

    // Registers the RPC verbs and the task manager module, and starts the coordinators of the
    // exports of this node. Called on every shard.
    future<> start();
    future<> stop();

    // The backup location of new exports, as this node stores the cluster configuration now: an
    // export request after ALTER CLUSTER on this node gets the new values.
    future<backup_config> get_backup_config();

    // Records the export `entry` in group0, with this node as its coordinator, unless an export with
    // the same ClientToken exists. Throws limit_exceeded when alternator_max_concurrent_exports
    // exports are in progress. An `entry` with the status FAILED records a failed export, and needs
    // no room under the limit.
    future<accept_result> accept(export_entry entry);

    // Checks that this node can write to the export directory and to the backup location of the
    // export: lists the objects there, writes a probe object, reads its size, tags it in the export directory and
    // deletes it. Returns the failure of the export if S3 refuses a step, for example S3AccessDenied.
    future<std::optional<failure>> check_locations(const export_entry& entry);

    // Writes the empty object `_started` to the export directory, as DynamoDB does. A failure is
    // logged: the finalization writes the object if it is missing.
    future<> write_started(const export_entry& entry);

    // Starts the abort of an export in progress: the export ends as FAILED, with the failure code
    // ExportAborted. Does nothing if the export is already aborting. Throws tasks::task_not_abortable
    // if the export already ended.
    future<> abort(export_id export_id);

private:
    // Deletes the local snapshot of an export, as the clear_snapshot_directory verb does. It searches only
    // the keyspace of the table, whose directory stays after a drop while it holds a snapshot. A table on
    // object storage has no local snapshot.
    future<> clear_snapshot(const export_entry& exp);
    // The verbs.
    future<std::optional<failure>> convert_tablet(export_id export_id, int32_t generation, sstring snapshot_name, int64_t tablet_id,
            int64_t first_token, int64_t last_token, std::vector<sstring> racks);
    future<> stop_conversions(export_id export_id, int32_t generation);
    // Runs a group0 command that changes the export `id` with `change`, which returns false if it
    // changes nothing. Returns whether the command was applied.
    future<bool> update_export(export_id id, std::string description, noncopyable_function<bool(db::system_keyspace::alternator_export_entry&)> change);
    // alternator_export_keep_backup, as this node stores the cluster configuration now.
    future<bool> keep_backup();

    future<> main_loop();
    future<> run_main_loop_once();
    // Starts the coordinator of the export with the generation in the background, unless it runs.
    void start_coordinator(export_id export_id, int32_t generation);
    future<> coordinate(export_id export_id, int32_t generation);
    // Runs the cleanup in S3 of the failed export `exp` again in the background, unless it runs.
    void start_cleanup(const export_entry& exp);
};

} // namespace alternator
