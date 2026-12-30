/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <cstdint>
#include <optional>
#include <string_view>

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/loop.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/sstring.hh>
#include <seastar/util/noncopyable_function.hh>

#include "alternator/export_types.hh"
#include "db_clock.hh"
#include "schema/schema_fwd.hh"
#include "seastarx.hh"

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
sstring export_id_to_string(export_id id);
// Returns nullopt for a string of a different shape.
std::optional<export_id> export_id_from_string(std::string_view export_id);

// The keyspace of the Alternator table `table_name`. Alternator keeps each table in a keyspace of its own.
sstring export_keyspace_name(std::string_view table_name);

// The status of an export. The table stores its name as text. in_progress, completed and failed are the ExportStatus
// values of DynamoDB. The other values are internal: DescribeExport shows them as IN_PROGRESS. This version writes only
// failed.
enum class export_status {
    in_progress,
    aborting,
    completed,
    failed,
    // A name that this version does not know, for example of a newer version during an upgrade. Never written.
    unknown,
};

std::string_view export_status_to_string(export_status status);
// Returns export_status::unknown for a name that this version does not know.
export_status export_status_from_string(std::string_view name);

// An export, as a row of system.alternator_exports. A member that is not optional always has a value
// in the row. The value can be empty.
struct export_entry {
    bool has_ended() const {
        return status == export_status::completed || status == export_status::failed;
    }

    // The keyspace of the exported table.
    sstring keyspace_name() const {
        return export_keyspace_name(table_name);
    }

    // The key: the name of the exported table and the export id. Each ExportArn holds both.
    sstring table_name;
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
    // The members below, to tablet_count, are empty in this version. The export will write its
    // phase, the location of its backup, and the number of tablets of its snapshot.
    sstring phase;
    sstring backup_bucket;
    sstring backup_prefix;
    sstring backup_endpoint;
    std::optional<int32_t> tablet_count;
    // The ExportTime of the export.
    db_clock::time_point export_time;
    // The StartTime of the export.
    db_clock::time_point accepted_at;
    // The EndTime of the export.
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

// Keeps the Alternator exports to S3 in group0 (system.alternator_exports), with the ClientToken
// of each request (system.alternator_export_client_tokens). The export of the table does not run
// yet: each export is FAILED when it is recorded.
class export_service {
private:
    cql3::query_processor& _qp;
    service::raft_group0_client& _group0_client;
    abort_source _as;
    gate _gate;

    // The number of rows of system.alternator_exports, with the incomplete rows.
    future<int64_t> count_exports();

public:
    export_service(cql3::query_processor& qp, service::raft_group0_client& group0_client);

    future<> stop();

    // Records the export `entry` in group0, and returns nullopt. If an earlier export has the ClientToken of `entry`,
    // records nothing, and returns the ClientToken row of that export. Fails with TableNotFoundException if the table
    // of `entry` was deleted, also if a new table has its name. Fails with LimitExceededException if the cluster has
    // 5000 exports. Runs on shard 0. `stop_as`, of shard 0, ends the wait for group0. At `deadline`, the wait fails
    // with a raft_operation_timeout_error. Then group0 can still record the export later. If other changes of group0
    // come first 10 times, fails with a std::runtime_error.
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
    future<std::optional<export_client_token_entry>> get_client_token(std::string_view client_token);
};

} // namespace alternator
