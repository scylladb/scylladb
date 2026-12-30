/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <map>
#include <set>
#include <optional>
#include <stdexcept>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/metrics_registration.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/shared_ptr.hh>

#include "db/pitr/archive_storage.hh"
#include "db/pitr/replay_request.hh"
#include "mutation/mutation.hh"
#include "seastarx.hh"
#include "utils/chunked_vector.hh"

namespace gms {
class gossiper;
}

namespace locator {
class shared_token_metadata;
}

namespace netw {
class messaging_service;
}

namespace replica {
class database;
}

namespace service {
class storage_proxy;
}

namespace db::pitr {

class archiver;

/// An error of a restore that trying again won't solve.
class restore_error : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

/// Restores the data of a table by its archived commitlog: writes again, to a
/// new table and with the original write timestamps, what was written to the
/// source table until the time to restore to. See
/// docs/dev/point-in-time-recovery.md.
///
/// The work is divided between the nodes by the nodes that wrote the commitlog,
/// and the archive of each of these is divided to parts. Each node, on each
/// shard, handles one such part at a time.
class replayer final : public peering_sharded_service<replayer> {
public:
    struct config {
        // Where reading the archive, and sending the writes, runs.
        scheduling_group sched_group;
    };
    /// A node that wrote a commitlog, and a part of its archive:
    /// replay_request::part, or for the late objects, `part` + `parts`.
    using writer = std::pair<locator::host_id, uint32_t>;
    /// What is left to do, so that after a failure only this is tried again.
    struct progress {
        // The nodes that archived all their writes until the time to restore to.
        // A node that isn't here is down, or was when we last checked.
        std::unordered_set<locator::host_id> archived;
        // See replay_request::parts, or 0 if this wasn't decided yet. Must not
        // change during the restore.
        uint32_t parts = 0;
        std::vector<replay_request> left;
        // The other writers. They were replayed until the end.
        std::set<writer> replayed;
        uint64_t writes = 0;
    };

    replayer(config cfg, replica::database& db, service::storage_proxy& proxy, sstables::storage_manager& sstm, cluster_config_manager& ccm,
            const locator::shared_token_metadata& stm, gms::gossiper& gossiper, archiver& archiver, netw::messaging_service& ms);
    future<> stop();

    /// Restores into `table` the data of `source_table`, using all the live
    /// nodes. Fails if a part of it failed, and then can be called again with
    /// the same `progress`, unless the error is a restore_error. Doesn't use the
    /// source table itself, which may no longer exist.
    future<> replay_in_cluster(table_id table, table_id source_table, api::timestamp_type until, progress& progress, abort_source& as);

    /// Waits until no live node writes to the table. There may be such nodes
    /// after replay_in_cluster() was aborted or failed, also in another node
    /// that ran it earlier.
    future<> stop_in_cluster(table_id table, abort_source& as);

private:
    // The replays into one table on this shard. Exists only while there are any.
    struct table_replays {
        abort_source as;
        gate running;
        // Set when they are being stopped, and resolves when they stopped.
        std::optional<shared_future<>> stopped;
    };
    struct stats {
        uint64_t writes = 0;
        uint64_t bytes = 0;
        uint64_t errors = 0;
    };

    std::vector<locator::host_id> live_nodes() const;
    // Has every live node that isn't in progress.archived archive what it wrote
    // until now. Returns the nodes to add there: these nodes, and those that are
    // down but had already archived everything until the time to restore to.
    // Only what is listed after this is sure to include all their writes.
    future<std::vector<locator::host_id>> archive_in_cluster(const progress& progress, api::timestamp_type until, abort_source& as);
    // Fails if any other node may still come back with writes to restore.
    void check_all_archived(const progress& progress) const;
    // The nodes that wrote anything to the archive, in all their parts. Also
    // decides progress.parts.
    future<utils::chunked_vector<replay_request>> find_writers(table_id table, table_id source_table, api::timestamp_type until, progress& progress,
            abort_source& as);

    // Replays what is in progress.left.
    future<> replay_left(progress& progress, abort_source& as);

    // The handlers of the RPC verbs.
    future<replay_result> replay(replay_request request);
    future<> stop_replay(table_id table);

    future<replay_result> do_replay(const replay_request& request, abort_source& as);
    // Returns how many writes were restored. Takes `large` if the table has a
    // lot in the object.
    future<uint64_t> replay_object(const archive_storage& storage, sstring key, const archive_object_name& name, const replay_request& request, semaphore& large,
            abort_source& as);
    future<> write(const replay_request& request, utils::chunked_vector<mutation> mutations);

    config _cfg;
    replica::database& _db;
    service::storage_proxy& _proxy;
    sstables::storage_manager& _sstm;
    cluster_config_manager& _ccm;
    const locator::shared_token_metadata& _stm;
    gms::gossiper& _gossiper;
    archiver& _archiver;
    netw::messaging_service& _ms;
    std::unordered_map<table_id, lw_shared_ptr<table_replays>> _replays;
    stats _stats;
    seastar::metrics::metric_groups _metrics;
    abort_source _as;
    gate _gate;
};

}
