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
#include "db/system_keyspace.hh"
#include "db_clock.hh"
#include "seastarx.hh"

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

// Keeps the Alternator exports to S3 in group0 (system.alternator_exports), with the ClientToken
// of each request (system.alternator_export_client_tokens). The export of the table does not run
// yet: each export is FAILED when it is recorded.
class export_service : public seastar::peering_sharded_service<export_service> {
public:
    using export_entry = db::system_keyspace::alternator_export_entry;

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
    sharded<db::system_keyspace>& _sys_ks;
    service::raft_group0_client& _group0_client;
    abort_source _as;
    gate _gate;

public:
    export_service(sharded<db::system_keyspace>& sys_ks, service::raft_group0_client& group0_client);

    future<> stop();

    // Records the export `entry` in group0, unless an export with the same ClientToken exists.
    future<accept_result> accept(export_entry entry);
};

} // namespace alternator
