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
#include <seastar/core/metrics_registration.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/sstring.hh>

#include "db_clock.hh"
#include "dht/i_partitioner_fwd.hh"
#include "locator/tablet_types.hh"
#include "seastarx.hh"
#include "service/session.hh"
#include "utils/UUID.hh"

namespace service {
class storage_proxy;
class storage_service;
struct tablet_operation_alternator_export_result;
struct alternator_export_finalize_result;
}
namespace netw { class messaging_service; }
namespace tasks { class task_manager; }
namespace db { class system_keyspace; }

namespace alternator {

// An Alternator export to S3 (ExportTableToPointInTime) is identified by a time UUID, which is
// also the id of its task in the task manager. In the ExportArn and in the S3 keys it is written
// the way DynamoDB writes export ids: the accept time in milliseconds since the epoch (14
// digits), a dash and 8 hex digits, e.g. "01695353076000-06e2188f". The UUID is made of exactly
// these two parts, so it can be read back from the ARN.
utils::UUID make_export_id(db_clock::time_point accepted_at);
sstring export_id_to_string(utils::UUID export_id);
// Returns nullopt for a string of a different shape.
std::optional<utils::UUID> export_id_from_string(std::string_view export_id);

// The key prefix of all of the S3 objects of an export: the S3Prefix of the request (empty if
// none), then "AWSDynamoDB/<export id>/", as DynamoDB does.
sstring export_s3_key_prefix(std::string_view s3_prefix, utils::UUID export_id);

// Runs the parts of the export to S3 which are done by a node: exporting a tablet to a data file,
// and writing the manifests once all of the tablets were exported. The topology coordinator asks
// for them over RPC, see `alternator_export` in service/topology_coordinator.cc. Runs on every
// node, whether or not it serves Alternator requests, because any node can hold a tablet.
// Exports run in the export/import scheduling group, a maintenance group.
class export_task_module;

// Each export is also a task of the task manager, in module "alternator_exports", with the export's
// UUID as its id. It shows the progress of the export (in tablets), and aborting it aborts the export.
class export_service : public seastar::peering_sharded_service<export_service> {
    sharded<service::storage_proxy>& _proxy;
    sharded<service::storage_service>& _ss;
    netw::messaging_service& _ms;
    sharded<db::system_keyspace>& _sys_ks;
    tasks::task_manager& _tm;
    shared_ptr<export_task_module> _task_module;
    abort_source _as;
    gate _gate;

    struct stats {
        uint64_t tablets_exported = 0;
        uint64_t tablet_export_failures = 0;
        uint64_t items_exported = 0;
        uint64_t bytes_exported = 0;
        uint64_t exports_finalized = 0;
        uint64_t tablet_exports_running = 0;
    } _stats;
    seastar::metrics::metric_groups _metrics;

public:
    export_service(sharded<service::storage_proxy>& proxy, sharded<service::storage_service>& ss,
            netw::messaging_service& ms, sharded<db::system_keyspace>& sys_ks, tasks::task_manager& tm);
    ~export_service();

    // Registers the RPC verbs and the task manager module. Called on every shard.
    future<> start();
    future<> stop();

private:
    friend class export_virtual_task;
    // Runs on the shard of the tablet replica that the topology coordinator chose.
    future<service::tablet_operation_alternator_export_result> export_tablet(locator::global_tablet_id gid, utils::UUID export_id,
            service::session_id session, dht::token_range range);
    future<service::alternator_export_finalize_result> finalize(utils::UUID export_id);
};

} // namespace alternator
