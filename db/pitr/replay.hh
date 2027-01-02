/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include <map>
#include <optional>
#include <set>
#include <stdexcept>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <seastar/core/abort_source.hh>
#include <seastar/core/future.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/lowres_clock.hh>
#include <seastar/core/metrics_registration.hh>
#include <seastar/core/scheduling.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/sharded.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/shared_ptr.hh>
#include <seastar/util/noncopyable_function.hh>

#include "bytes_fwd.hh"
#include "db/pitr/archive_status.hh"
#include "db/pitr/archive_storage.hh"
#include "db/pitr/base.hh"
#include "db/pitr/repair.hh"
#include "db/pitr/replay_request.hh"
#include "dht/token.hh"
#include "mutation/mutation.hh"
#include "seastarx.hh"
#include "utils/chunked_vector.hh"

namespace gms {
class gossiper;
}

namespace locator {
class effective_replication_map;
class shared_token_metadata;
class topology;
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
class history_uploader;

/// The text of an error, for storing it in a system table. The error may quote
/// what is in an object of the archive, which can be anything, so this replaces
/// unusual characters, and limits the length.
std::string printable_error(const std::exception& e);
std::string printable_error(const std::exception_ptr& e);

/// How long a restore tries again after a problem that the administrator may
/// solve, such as a lost key, before it continues without some of the data and
/// adds a warning. Long enough for a node or a key server to restart.
lowres_clock::duration restore_patience();

/// Restores the data of a table by its archived commitlog: writes again, to a
/// new table and with the original write timestamps, what was written to the
/// source table until the time to restore to. If the table already has the data
/// of a base, only what is after the base is written. See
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
    /// Which writers are left to replay, by where their nodes are.
    class writer_queue {
        std::map<std::pair<sstring, sstring>, std::map<locator::host_id, std::set<uint32_t>>> _racks;
        size_t _size = 0;
    public:
        size_t size() const { return _size; }
        bool contains(const replay_request&) const;
        bool empty() const { return !_size; }
        void add(const replay_request&);
        // Takes out the best one for this node: its own, or of its rack, so that
        // the writes don't need to leave the rack, or of its datacenter.
        writer take(const sstring& dc, const sstring& rack, locator::host_id host);
    };
    /// What was done, so that after a failure only the rest is tried again. The
    /// leader saves most of it, for the next leader: see save().
    struct progress {
        enum class loss {
            nothing,
            // What was not flushed yet.
            unflushed,
            everything,
        };
        struct flushed_writer {
            uint64_t from;
            // Its archive was replayed until the end.
            bool done;
        };
        // If the table already has the data of a base: where the base ends in
        // the commitlog of each node.
        std::optional<base_positions> base;
        // The table already has the data of a base. If `base` isn't set, a
        // previous leader loaded it, and we didn't read yet where it ends.
        bool base_loaded = false;
        // The nodes that may have the only copy of some data of the base, until
        // the table is repaired: all those that were in the cluster since the
        // load of the base began.
        std::unordered_set<locator::host_id> base_nodes;
        // Since when every attempt to load the base fails.
        std::optional<lowres_clock::time_point> base_fails_since;
        // Those of the base that could not be loaded when we last checked each
        // of them, if this failed for a long time.
        std::unordered_set<sstables::sstable_id> bad_sstables;
        // The nodes that archived all their writes until the time to restore to.
        // A node that isn't here is down, or was when we last checked.
        std::unordered_set<locator::host_id> archived;
        // See replay_request::parts, or 0 if this wasn't decided yet. Must not
        // change during the restore.
        uint32_t parts = 0;
        // For each writer, what is left of its archive to replay.
        std::map<writer, replay_request> archives;
        // Those that weren't replayed until their end.
        writer_queue left;
        // Where `archives` and `left` were when all the nodes last flushed the
        // table. If a node restarts, we need to go back only to there.
        std::map<writer, flushed_writer> flushed_until;
        struct waiting_for_key {
            lowres_clock::time_point since;
            // We waited long enough. What no node can read is skipped.
            bool gave_up = false;
        };
        // The writers of which a part is encrypted with a key that no live node
        // can use.
        std::map<writer, waiting_for_key> without_key;
        // What to show the users about this, although the restore makes progress
        // with the other writers. Empty if there is no such problem now.
        sstring key_problem;
        db_clock::time_point key_problem_since;
        uint64_t writes = 0;
        // Each node that was alive since the replay began, and its gossip
        // generation then, which changes when a node restarts.
        std::unordered_map<locator::host_id, int32_t> up;
        // The nodes that were down when the replay began, at `began`, and that
        // we didn't see alive since then.
        std::unordered_set<locator::host_id> down;
        lowres_system_clock::time_point began;
        // Everything that was written is in sstables.
        bool flushed = true;
        // A part of what was written may be lost, because a node restarted or
        // went down.
        loss lost = loss::nothing;
        // The repair at the end, if it was already requested.
        std::optional<restore_repair_request> repair;
        // There is something new to save. Set back to false by whoever saves it.
        bool changed = false;
        // The users see that the restore is waiting for something. If it
        // continues, it should be saved soon, which also clears this.
        bool waiting = false;
        // How many times it was saved.
        uint64_t saves = 0;
        // What may be missing from the table, and why, such as a part of the
        // archive that could not be read. If there are very many, not all of
        // them.
        std::set<sstring> warnings;
    };

    replayer(config cfg, replica::database& db, service::storage_proxy& proxy, sstables::storage_manager& sstm, cluster_config_manager& ccm,
            const locator::shared_token_metadata& stm, gms::gossiper& gossiper, archiver& archiver, sharded<history_uploader>& history_uploader,
            netw::messaging_service& ms,
            cql3::query_processor& qp);
    future<> stop();

    /// Restores into `table` what was written to `source_table` with a timestamp
    /// after `after` (see replay_request) and until `until`, using all the live
    /// nodes. Fails if a part of it failed, and then can be called again with
    /// the same `progress`. Doesn't use the source table itself, which may no
    /// longer exist. It had no data before the time `since`, or else the base has
    /// all that it had then.
    ///
    /// Each write is sent to only one replica. When this returns, all the writes
    /// are in sstables, and a node for which has_no_data() is true has none of
    /// them. So the table is complete after a repair that leaves out only such
    /// nodes.
    ///
    /// Calls save_progress() at the beginning, at the end, and every few minutes
    /// between them.
    future<> replay_in_cluster(table_id table, table_id source_table, api::timestamp_type since, api::timestamp_type after, api::timestamp_type until, progress& progress,
            noncopyable_function<future<>()> save_progress, abort_source& as);

    /// The progress of restoring this table, for another node to continue if it
    /// becomes the leader. Valid only when replay_in_cluster() calls
    /// save_progress(), or after it returned.
    bytes save(table_id table, const progress& progress) const;
    /// The progress that another leader saved. If this node can't continue from
    /// there, and needs to start again, returns only what is still true.
    progress resume(table_id table, bytes_view saved) const;

    /// Whether this node was down since the replay began, so it can't have any of
    /// the restored data. This may change from true to false at any time.
    bool has_no_data(const progress& progress, locator::host_id host) const;

    /// Waits until no live node writes to the table. There may be such nodes
    /// after replay_in_cluster() was aborted or failed, also in another node
    /// that ran it earlier.
    future<> stop_in_cluster(table_id table, abort_source& as);

    struct cluster_status {
        // The live nodes.
        std::map<locator::host_id, archive_status> nodes;
        // Every write from before this time that reached any of these nodes is
        // in the archive, so if they are all lost now, this is the latest time
        // that a table can be restored to. Unset if there is no such time.
        std::optional<db_clock::time_point> latest_restorable_time;
        // Where this cluster is backed up, with its directory in the prefix.
        // Unset if continuous_backup_location is.
        std::optional<location> backup_location;
    };
    /// The state of the archiving in the live nodes. Fails if any of them
    /// doesn't answer.
    future<cluster_status> archive_status_in_cluster();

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
    // Updates progress.up, down and lost.
    void check_nodes(progress& progress) const;
    // Goes back to before what was lost.
    void forget_lost(table_id table, progress& progress) const;
    // Has every live node that isn't in progress.archived archive what it wrote
    // until now. Returns the nodes to add there: these nodes, and those that are
    // down but had already archived everything until the time to restore to.
    // Only what is listed after this is sure to include all their writes.
    future<std::vector<locator::host_id>> archive_in_cluster(const progress& progress, api::timestamp_type until, abort_source& as);
    // Fails if any other node may still come back with writes to restore.
    void check_all_archived(const progress& progress) const;
    // Adds a warning about each node that left the cluster and maybe didn't
    // archive all its writes until the time `until`. Returns false if there is
    // nothing new.
    future<bool> add_lost_writes(progress& progress, api::timestamp_type since, api::timestamp_type until, abort_source& as);
    // The nodes that wrote anything to the archive, in all their parts. Also
    // decides progress.parts.
    future<utils::chunked_vector<replay_request>> find_writers(table_id table, table_id source_table, api::timestamp_type after, api::timestamp_type until,
            progress& progress, abort_source& as);

    // What replay_in_cluster() does, except for waiting for `saving`.
    future<> replay_in_rounds(table_id table, table_id source_table, api::timestamp_type since, api::timestamp_type after, api::timestamp_type until, progress& progress,
            noncopyable_function<future<>()>& save_progress, future<>& saving, abort_source& as);
    // Replays what is in progress.left, or a part of it if it takes long. Stops
    // early if something was lost.
    future<> replay_left(table_id table, progress& progress, abort_source& as);
    // Has all the live nodes flush the table, and if nothing was lost, saves
    // what was replayed before this was called. More may be replayed while it
    // runs: that isn't saved, because only a part of it may have been flushed.
    // If a node went down since the replay began, or restarted since the last
    // flush, sets progress.lost instead.
    future<> flush_and_save(table_id table, progress& progress, noncopyable_function<future<>()>& save_progress, abort_source& as);

    // The handlers of the RPC verbs.
    future<replay_result> replay(replay_request request);
    future<> stop_replay(table_id table);

    future<replay_result> do_replay(const replay_request& request, abort_source& as);
    // Returns how many writes were restored. Takes `large` if the table has a
    // lot in the object.
    future<uint64_t> replay_object(const archive_storage& storage, sstring key, const archive_object_name& name, const replay_request& request, semaphore& large,
            abort_source& as);
    // Writes each of them to one replica.
    future<> write(const replay_request& request, utils::chunked_vector<mutation> mutations);
    // The live replica that should get this writer's writes.
    locator::host_id choose_target(const replay_request& request, const locator::effective_replication_map& erm, dht::token token) const;

    config _cfg;
    replica::database& _db;
    service::storage_proxy& _proxy;
    sstables::storage_manager& _sstm;
    cluster_config_manager& _ccm;
    const locator::shared_token_metadata& _stm;
    gms::gossiper& _gossiper;
    // When this node started, more or less.
    const lowres_system_clock::time_point _started = lowres_system_clock::now();
    archiver& _archiver;
    sharded<history_uploader>& _history_uploader;
    netw::messaging_service& _ms;
    cql3::query_processor& _qp;
    std::unordered_map<table_id, lw_shared_ptr<table_replays>> _replays;
    stats _stats;
    seastar::metrics::metric_groups _metrics;
    abort_source _as;
    gate _gate;
};

}
