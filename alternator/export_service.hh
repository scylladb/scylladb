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

// The values of export_entry::export_status. IN_PROGRESS, COMPLETED and FAILED are the ExportStatus
// values of DynamoDB. ABORTING is internal: DescribeExport shows it as IN_PROGRESS. This version
// writes only FAILED.
struct export_status {
    static constexpr std::string_view in_progress = "IN_PROGRESS";
    static constexpr std::string_view aborting = "ABORTING";
    static constexpr std::string_view completed = "COMPLETED";
    static constexpr std::string_view failed = "FAILED";
};

// An export, as a row of system.alternator_exports. A member that is not optional always has a value
// in the row. The value can be empty.
struct export_entry {
    // COMPLETED or FAILED.
    bool has_ended() const {
        return export_status == alternator::export_status::completed || export_status == alternator::export_status::failed;
    }

    // The keyspace of the exported table.
    sstring keyspace_name() const {
        return export_keyspace_name(table_name);
    }

    // The key: the name of the exported table and the export id. Each ExportArn holds both.
    sstring table_name;
    alternator::export_id export_id;
    sstring client_token;
    // The parameters of the request that Alternator supports, as JSON, without the ClientToken.
    // ExportTime is in milliseconds since the epoch, not in seconds.
    sstring request;
    ::table_id table_id;
    // The request DC: the datacenter of the node that accepted the request. Only the nodes of
    // this datacenter take part in the export.
    sstring dc;
    // One of the values of struct export_status.
    sstring export_status;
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
    sstring client_token;
    alternator::export_id export_id;
    // The request that used the token, as export_entry::request. A request with the same token
    // and other parameters is an error.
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
    future<std::optional<export_entry>> get_export(std::string_view table_name, export_id id);
    // Calls `f` for each export of one table. Only one page of the read is in memory.
    future<> for_each_export(std::string_view table_name, noncopyable_function<void(export_entry)> f);
    // Calls `f` for each export of all tables. Only one page of the read is in memory.
    future<> for_each_export(noncopyable_function<void(export_entry)> f);
    future<std::optional<export_client_token_entry>> get_client_token(const sstring& client_token);
};

} // namespace alternator
