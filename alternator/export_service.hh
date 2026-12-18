/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <optional>
#include <string_view>

#include <seastar/core/abort_source.hh>
#include <seastar/core/gate.hh>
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
class raft_group0_client;
}

namespace alternator {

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

// Keeps the Alternator exports to S3 in group0 (system.alternator_exports), with the ClientToken
// of each request (system.alternator_export_client_tokens). The export of the table does not run
// yet: each export is FAILED when it is recorded.
class export_service : public seastar::peering_sharded_service<export_service> {
public:
    // The outcome of accept().
    struct accept_result {
        // The export that has the ClientToken of the request: the new one, or an earlier one.
        alternator::export_id export_id;
        // The request of that export, as JSON.
        sstring request;
        // False if an earlier export has the ClientToken, and no export was recorded.
        bool created;
    };

private:
    cql3::query_processor& _qp;
    service::raft_group0_client& _group0_client;
    abort_source _as;
    gate _gate;

public:
    export_service(cql3::query_processor& qp, service::raft_group0_client& group0_client);

    future<> stop();

    // Records the export `entry` in group0, unless an export with the same ClientToken exists. Runs on
    // shard 0. `stop_as`, of shard 0, ends the wait for group0.
    future<accept_result> accept(export_entry entry, abort_source& stop_as);

    // The reads return what this node applied of group0.
    future<std::optional<export_entry>> get_export(export_id export_id);
    future<utils::chunked_vector<export_entry>> get_exports();
    future<std::optional<export_client_token_entry>> get_client_token(const sstring& client_token);
};

} // namespace alternator
