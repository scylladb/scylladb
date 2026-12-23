/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#pragma once

#include "locator/abstract_replication_strategy.hh"
#include "locator/tablets.hh"
#include "locator/tablet_metadata_guard.hh"
#include "message/messaging_service.hh"
#include "service/raft/raft_group_registry.hh"
#include "raft/bounded_clock.hh"
#include "service/strong_consistency/table_metrics.hh"
#include "service/topology_guard.hh"
#include "service/strong_consistency/raft_commitlog.hh"
#include "utils/hash.hh"

#include <seastar/core/lowres_clock.hh>
#include <seastar/core/timer.hh>
#include <seastar/util/noncopyable_function.hh>

#include <deque>
#include <source_location>

namespace cql3 {
class query_processor;
}

namespace db {
class system_keyspace;
}

namespace gms {
class gossiper;
}

namespace service {
class migration_manager;
}

namespace service::strong_consistency {

class raft_groups_storage;
struct snapshot_request;
struct snapshot_state;

class raft_server;
class raft_resize_tracker;

/// A cache of leader locations for raft groups where this node is not a replica.
/// Populated by the CQL transport layer after a redirect reveals the actual leader.
///
/// Uses a sweep-based eviction strategy tied to token_metadata updates:
/// begin_sweep() before iterating tablets, mark_seen() for each existing group,
/// end_sweep() to evict entries whose groups no longer exist.
class tablet_group_leader_cache {
    struct entry {
        locator::host_id leader;
        bool seen = false;
    };
    std::unordered_map<raft::group_id, entry> _entries;

public:
    void put(raft::group_id group, locator::host_id leader) {
        auto [it, inserted] = _entries.try_emplace(group, entry{leader});
        if (!inserted) {
            it->second.leader = leader;
        }
    }

    std::optional<locator::host_id> get(raft::group_id group) const {
        auto it = _entries.find(group);
        if (it != _entries.end()) {
            return it->second.leader;
        }
        return std::nullopt;
    }

    void erase(raft::group_id group) {
        _entries.erase(group);
    }

    void begin_sweep() {
        for (auto& [_, e] : _entries) {
            e.seen = false;
        }
    }

    void mark_seen(raft::group_id group) {
        auto it = _entries.find(group);
        if (it != _entries.end()) {
            it->second.seen = true;
        }
    }

    void end_sweep() {
        std::erase_if(_entries, [](const auto& p) { return !p.second.seen; });
    }
};

// Whether `replica` still hosts the group's raft log at this stage. The running
// group and commitlog replay both apply the rule: a replica that answers no has
// had its raft server torn down and its segment references given up, so replay must
// not recover a log for it.
bool hosts_raft_group(const locator::tablet_info& tinfo,
        const locator::tablet_transition_info* trinfo, const locator::tablet_replica& replica);

// The raft group configuration implied by a tablet's replica set and the stage its
// migration is in.
raft::config_member_set expected_raft_config(const locator::tablet_info& tinfo,
        const locator::tablet_transition_info* trinfo);

/// A sharded service responsible for the lifecycle and access
/// management of all Raft groups for strongly consistent tablets hosted on this node.
///
/// Listens for token_metadata updates to automatically start Raft servers for tablets newly
/// assigned to this node and schedule the deletion of Raft servers for tablets that have moved away.
///
/// It serves as the entry point for read and write requests via acquire_server() method. It is guaranteed
/// that the raft::server instance and its associated state managed by groups_manager cannot be
/// stopped or destroyed while the returned raft_server object is alive.
///
/// Runs a background fiber (leader_info_updater) per group that monitors the raft::server state
/// and computes the next write timestamp as soon as the server becomes leader.
/// This allows write requests to proceed without waiting for read_barrier(),
/// which would otherwise be needed to compute the timestamp.
class groups_manager : public peering_sharded_service<groups_manager> {
    class state_machine_impl;
    class rpc_impl;

    friend class raft_server;

    struct leader_info {
        // The Raft term this structure describes.
        raft::term_t term;

        // The last timestamp used for mutations in this term.
        api::timestamp_type last_timestamp;
    };

    // A group can be deleted and started again while its entry exists (the
    // tablet leaves the shard and returns before the deletion finishes), so
    // the fields may describe different incarnations of the raft::server:
    //  - `gate` is replaced by every start. A holder only defers the deletion
    //    that closed that very gate, i.e. the destruction of that incarnation.
    //  - `server` is the last started server until its deletion resets it.
    //    Once a restart is queued behind a pending deletion, `gate` is already
    //    the new incarnation's while `server` is still the old one's.
    //  - `server_control_op` chains starts, deletions and priority list pushes
    //    (chain_control_op()). If it is available, the last operation was a
    //    start or a push behind one: a finished deletion either erased the
    //    entry or has a start queued behind it.
    // So `server` is the live server of the current `gate` iff
    // `server_control_op` is available. Dereference it only via
    // try_acquire_server(), acquire_server(), or from a control operation.
    // The exception is reading the leader a non-null `server` knows of, which
    // may be an older incarnation's: the deletion destroys the server and
    // resets `server` without yielding in between.
    struct raft_group_state : public boost::intrusive::list_base_hook<boost::intrusive::link_mode<boost::intrusive::auto_unlink>> {
        bool has_tablet = false;
        // Set by update(). A resize child gets its parent's tablet.
        locator::global_tablet_id tablet{table_id{}, locator::tablet_id(0)};
        lw_shared_ptr<gate> gate = nullptr;
        raft::server* server = nullptr;
        // Of the table of this tablet; expires when the table is dropped.
        seastar::weak_ptr<table_metrics> metrics;
        // Owned by the raft::server. Cleared before that server is destroyed,
        // so the commitlog's flush handler never sees a dangling pointer.
        raft_groups_storage* storage = nullptr;

        shared_future<> server_control_op = make_ready_future<>();

        // The priority members of the raft server; refreshed by update(), and for a child of
        // a resize by the leader_info_updater() of its parent.
        std::vector<raft::server_id> priority_members;
        // While armed, the raft server gets no priority members; see maybe_reset_priority_members().
        timer<lowres_clock> priority_members_hold;
        // When this replica gained the leadership lately, oldest first.
        std::deque<lowres_clock::time_point> leadership_gains;

        std::vector<raft::server_id> effective_priority_members() const {
            return priority_members_hold.armed() ? std::vector<raft::server_id>{} : priority_members;
        }

        // Populated only when this node thinks it's a tablet raft group leader.
        std::optional<leader_info> leader_info = std::nullopt;
        condition_variable leader_info_cond = condition_variable();
        future<> leader_info_updater = make_ready_future<>();

        // The seal proposer appends one command at a time, so that the unsealed writes and the
        // pending seals it decides by are up to date.
        bool seal_command_in_flight = false;

        // Aborts the migration RPC running on the group. The next one aborts it: the
        // coordinator retries a failed attempt on every replica, and the retry supersedes
        // the calls of the previous attempt that are still running.
        lw_shared_ptr<abort_source> migration_rpc_as;
    };

    netw::messaging_service& _ms;
    raft_group_registry& _raft_gr;
    cql3::query_processor& _qp;
    replica::database& _db;
    service::migration_manager& _mm;
    db::system_keyspace& _sys_ks;
    gms::feature_service& _features;
    gms::gossiper& _gossiper;
    raft_resize_tracker& _resize_tracker;
    // The logs commitlog replay recovered on this shard, by group, during start():
    // update_raft_group() hands a group its own when it queues the group's start, and
    // start() releases those of the groups this shard does not host. Empty once start()
    // is done.
    recovered_raft_logs _recovered_logs;
    std::unordered_map<raft::group_id, raft_group_state> _raft_groups = {};
    // Keyed by keyspace and table name, which is what the series are labelled
    // with, so that two entries can never register colliding series.
    using table_metrics_map = std::unordered_map<std::pair<sstring, sstring>, table_metrics, utils::tuple_hash>;
    table_metrics_map _table_metrics;
    boost::intrusive::list<raft_group_state, boost::intrusive::constant_time_size<false>> _starting_groups;
    locator::token_metadata_ptr _pending_tm = nullptr;
    bool _started = false;
    // Requested on every shard by stop_all_shards() before it does anything else.
    abort_source _as;

    tablet_group_leader_cache _leader_cache;

    // Seals the data of the groups this shard leads, and promotes the seals: a seal is appended
    // to a group's log once enough has been written since the last one, or the oldest unsealed
    // write is old enough, while fewer than max_pending_seals wait for their promotion. The
    // newest seal every replica has applied is promoted.
    class seal_proposer {
        groups_manager& _gm;
        future<> _fiber = make_ready_future<>();
        condition_variable _seal_due;
        gate _gate;

        future<> run();
        // `applied_seal` is set only when it is time to promote.
        future<> promote_and_seal(raft::group_id gid, raft_group_state& state, std::optional<api::timestamp_type> applied_seal);
        future<> maybe_seal(raft::group_id gid, raft_group_state& state);
        // `applied_seal` is the newest seal every replica of the group has applied.
        future<> maybe_promote(raft::group_id gid, raft_group_state& state, api::timestamp_type applied_seal);
        // Appends the command and waits until this replica applied it. Logs a failure
        // instead of throwing.
        future<> append(raft_server& srv, raft::group_id gid,
                noncopyable_function<raft_command(api::timestamp_type, raft::term_t)> make_command);
    public:
        explicit seal_proposer(groups_manager& gm) : _gm(gm) {}
        void start();
        void request_seal() noexcept { _seal_due.signal(); }
        // The manager's abort source must be requested first.
        future<> stop();
    };
    seal_proposer _seal_proposer{*this};

    // Keeps the flush handler registered. The handler forwards each round's
    // position to every group; see raft_commitlog::mark_segment_closed().
    std::optional<db::commitlog::flush_handler_anchor> _flush_handler;

    // The bounds of every group's raft server. A test changes them with error
    // injections, which start() reads before any group starts, so that the
    // commitlog is checked against the bounds the groups run with.
    size_t _raft_max_log_size = raft_max_log_size;
    // Half of max_log_size: a leader's log never grows past max_log_size, so a
    // threshold that high could be out of reach and the log never trimmed.
    size_t _raft_snapshot_threshold_log_size = raft_max_log_size / 2;
    size_t _raft_snapshot_trailing_size = raft_snapshot_trailing_size;
    size_t _raft_snapshot_trailing = raft::server::configuration{}.snapshot_trailing;
    size_t _raft_max_command_size = raft_max_command_size;

    // LeaseGuard clock backend, shared by all raft groups on this shard. Reads
    // bounded-uncertainty time from the selected source (kernel NTP state via
    // adjtimex, or the AWS ClockBound daemon), chosen once at construction from
    // db::config::strong_consistency_lease_clock_source. It is
    // stateful and outlives every raft::server this manager creates (servers are
    // stopped in stop()/schedule_raft_group_deletion() before the manager is
    // destroyed), so passing a reference to it in each server's leaseguard
    // configuration is safe. With leader leases disabled it is adjtimex, and only
    // its elapsed-time reading is used.
    std::unique_ptr<raft::bounded_clock> _bounded_clock;
    // The lease duration (Delta) every group on this shard uses; see
    // lease_duration() in the .cc.
    std::chrono::milliseconds _lease_duration{};

    // Should be called on the shard that hosts the Raft group. Returns the group's
    // server and its persistence, which the server owns.
    future<std::pair<raft::server*, raft_groups_storage*>> start_raft_group(locator::global_tablet_id tablet,
        raft::group_id group_id,
        locator::token_metadata_ptr tm,
        lw_shared_ptr<raft::server_stats> server_stats,
        lw_shared_ptr<raft_rpc::stats> rpc_stats,
        lw_shared_ptr<state_machine_stats> apply_stats,
        std::vector<raft::server_id> priority_members,
        lw_shared_ptr<replica::table> table,
        recovered_raft_log recovered);

    // Creates them if the table does not have any yet.
    table_metrics& get_table_metrics(const schema& s);

    void register_seal_boundaries_provider(replica::table& t);

    // Serves stream_group_snapshot on the shard of the group. Takes the list of the sstables
    // of the group's tablet once, streams exactly those to the replica which asks, and returns
    // the state of the group as it was at the moment the list was taken. The list holds
    // everything applied up to req.idx, and possibly some of what was applied above it.
    // Throws when the group's server is not available on this shard, or can't serve the
    // snapshot. A group whose tablet is resized is refused.
    // A snapshot below the group's truncate record or promoted seal is refused, and a newer
    // one is requested for the retry.
    future<snapshot_state> stream_group_snapshot(snapshot_request req);

    // Read from the group's storage; nothing while the group does not run on this shard.
    std::optional<replica::seal_boundaries> seal_boundaries_for(raft::group_id id) const;

    // Groups named by id, with the tablet each one serves to locate it by.
    using tablet_per_group = std::unordered_map<raft::group_id, locator::global_tablet_id>;
    using applied_seal_per_group = std::unordered_map<raft::group_id, api::timestamp_type>;
    // The newest seal this shard has applied for each of `groups`, which it must host. A group
    // that does not run here is left out.
    future<applied_seal_per_group> get_applied_seals(const tablet_per_group& groups) const;

    // For every group this shard leads with a seal to promote, the newest seal all of its
    // members have applied: the newest one which may be promoted. Groups a member did not
    // answer for are left out.
    future<std::unordered_map<raft::group_id, api::timestamp_type>> min_applied_seals();

    // A table keeps its metrics until it is dropped, even once its last tablet
    // has left this shard, or the sum over the shards would go backwards.
    void drop_dropped_tables_metrics();

    // Marks the group as hosted by this shard and sets its priority members. Queues the start of
    // its raft::server behind the previous control operation, unless the server is started or
    // starting already and not being deleted.
    const raft_group_state& update_raft_group(locator::global_tablet_id tablet, raft::group_id group_id,
        std::vector<raft::server_id> priority_members, const locator::token_metadata_ptr& tm,
        lw_shared_ptr<replica::table> table);

    // Waits until a just started server knows a leader, so that it is ready to serve
    // requests once wait_for_groups_to_start() reports it.
    future<> wait_for_first_leader(locator::global_tablet_id tablet, raft::group_id group_id,
        raft_group_state& state, gate& g);

    // At node_shutdown, keep the group's commitlog segments and its row for the restart. Drop
    // them at tablet_left: this shard hosts the group again only after a cleanup.
    enum class group_deletion_reason { tablet_left, node_shutdown };

    void schedule_raft_group_deletion(raft::group_id group_id, raft_group_state& group_state,
        group_deletion_reason reason);

    void schedule_raft_groups_deletion(group_deletion_reason reason);

    // Deletes the sstables on the list of sstables to delete of a group whose server is gone.
    future<> delete_sstables_to_delete(raft::group_id group_id, table_id table);

    // Queues a start or deletion of the group's raft::server behind the
    // previous one; at most one control operation runs per group. `op` is
    // kept alive until it completes.
    //
    // Control operations must not fail; a failure aborts the node regardless
    // of abort_on_internal_error, since the chain can't recover: a failed
    // start can't be retried (the first attempt consumes the raft log entries
    // replayed from the commitlog) and can't be left in place (every later
    // operation would inherit the failure). Readers rely on this: an
    // available `server_control_op` means "started".
    static void chain_control_op(raft_group_state& state, raft::group_id id,
            noncopyable_function<future<>()> op,
            std::source_location loc = std::source_location::current());

    // Handle to the group's server, or nullopt if the group is being deleted
    // or (re)started. Unlike acquire_server(), doesn't wait for a start.
    static std::optional<raft_server> try_acquire_server(raft_group_state& state);

    // Appends a truncate of the group's data to the log of the group `gid` of `table` if this
    // replica leads it, and tells whether the entry is committed. Runs on the shard which the
    // topology coordinator names as the one hosting the group. Waits until the entry commits,
    // the topology session of `frozen_guard` closes, or the manager stops. Answers "not
    // committed" if the manager is stopping when the call arrives or stops during it.
    future<bool> truncate_tablet_group(table_id table, raft::group_id gid, utils::UUID request_id,
            service::frozen_topology_guard frozen_guard);

    future<> leader_info_updater(raft_group_state& state, table_id table, raft::group_id gid);

    // Guards against a ping-pong of the leadership: withdraws the priority members of a
    // group for a while once this replica has gained its leadership too often.
    static void maybe_reset_priority_members(raft_group_state& state, raft::group_id gid);

    // Replaces the priority members of the group's raft server. A started or starting server
    // gets them after the control operation in flight, if any.
    static void set_priority_members(raft_group_state& state, raft::group_id gid, std::vector<raft::server_id> members);

    void init_messaging_service();

    // Unregisters the RPC handlers, waiting for those that are running. Has to complete
    // on every shard before stop_shard() runs on any: a handler that runs on one shard
    // forwards to another, whose stop_shard() deletes the raft groups the handler uses.
    future<> uninit_messaging_service();

    // Deletes every raft::server of this shard and waits for that.
    future<> stop_shard();

    // Makes the pending replica of a tablet at sc_snapshot_transfer catch up with the
    // group's leader, with a read barrier. Called through the wait_for_snapshot_transfer
    // RPC, on the pending replica.
    //
    // This and sync_raft_group_config() run on behalf of handle_migration_rpc(), with the
    // group's raft server, the guard of the tablet's metadata, and an abort source the
    // guard and the coordinator's deadline trigger.
    future<> wait_for_snapshot_transfer(locator::global_tablet_id tablet, raft::group_id group_id, const raft_server& server,
            locator::tablet_metadata_guard& guard, abort_source& as);

    // Drives the raft group of one tablet in transition to the configuration its
    // current migration stage implies, and doesn't return until it got there.
    //
    // A failure is per tablet: the topology coordinator receives it as a failed
    // background action of that one tablet, and the stage logic decides what to do
    // about it - retry, exclude a replica, or roll back.
    //
    // Called through the sync_raft_group_config RPC, on the serving replicas of the stage
    // the RPC was sent for: those that can be elected at the stage, and those whose
    // configuration has to be checked. The leader proposes the change; a follower
    // catches up. Returns once this replica has the configuration and, if the stage
    // expects it to be a voter, names a leader that is a voter of it.
    future<> sync_raft_group_config(locator::global_tablet_id tablet, raft::group_id group_id, const raft_server& server,
            locator::tablet_metadata_guard& guard, abort_source& as);

    using migration_rpc_method = future<> (groups_manager::*)(locator::global_tablet_id tablet,
            raft::group_id group_id, const raft_server& server, locator::tablet_metadata_guard& guard, abort_source& as);

    // Handles an RPC the topology coordinator sends about one tablet at one stage of its
    // migration: checks the destination, the deadline and the shard, and catches up with
    // group0. Then, on the target shard, fails unless the tablet is still at `stage` of
    // the migration `session` identifies, and runs `method`. The call holds a
    // tablet_metadata_guard, so it ends as soon as the stage moves on, and the barrier of
    // a later stage waits for it.
    future<> handle_migration_rpc(const char* verb, seastar::rpc::opt_time_point timeout, raft::server_id dst_id,
            locator::global_tablet_id tablet, raft::group_id group_id, unsigned shard,
            service::session_id session, sstring stage_name, migration_rpc_method method);

public:
    groups_manager(netw::messaging_service& ms, raft_group_registry& raft_gr,
        cql3::query_processor& qp, replica::database& _db, service::migration_manager& mm, db::system_keyspace& sys_ks,
        gms::feature_service& features, gms::gossiper& gossiper, sharded<raft_resize_tracker>& resize_tracker);

    // Called whenever a new token_metadata is published on this shard.
    // Starts raft::server instances for all strongly consistent tablets now
    // residing on this shard, and schedules removal of servers for tablets
    // that have moved away.
    //
    // Note that the method is synchronous: it only initiates these operations
    // and does not wait for their completion.
    void update(locator::token_metadata_ptr new_tm);

    // The raft_server instance is used to submit write commands and perform read_barrier() before reads.
    future<raft_server> acquire_server(table_id table_id, raft::group_id group_id, abort_source& as);

    // Called during node boot. Starts all raft::server instances corresponding
    // to the latest group0 state in the background. `recovered_logs` is what
    // commitlog replay recovered on this shard, empty if there was no replay.
    future<> start(recovered_raft_logs recovered_logs);

    // Stops the groups of every shard, from any shard: unregisters the RPC handlers
    // on every shard, waiting for those still running, and then stops every shard.
    // A call after an earlier call ended does nothing. Calls must not overlap.
    // There is no stop(): sharded<>::stop() only destroys the instances.
    future<> stop_all_shards();

    // Hands Raft leadership over to another replica for every strongly consistent
    // tablet group hosted on this shard which this node currently leads.
    //
    // Transferring leadership takes a round of Raft RPCs with the other replicas,
    // so it must run while messaging_service is still up. In a normal shutdown,
    // stop_all_shards() runs after storage_service::stop_transport() has shut the
    // transport down, so we need a separate entry point to trigger stepdown().
    future<> stepdown_leaders();

    future<> wait_for_groups_to_start(lowres_clock::time_point timeout);

    // Called by tablet cleanup, the point at which a replica has definitively left the
    // group, before the tablet's storage is removed.
    //
    // Waits for the teardown of the group's raft server, which update() scheduled when
    // the stage that ended this replica's hosting was published. The teardown erases the
    // group's row, and start() erased those of the groups it did not start, so a tablet
    // migrated back here later rejoins the group with no history of its previous membership.
    //
    // Idempotent. A group whose raft server is running and not being deleted is an
    // internal error: the caller has checked that the stage ended the hosting.
    future<> wait_for_group_deletion(raft::group_id group_id);

    // Sends an RPC to every host that holds a tablet replica of the given table, asking it to wait
    // until the raft groups for those tablets are started and ready to serve queries.
    // For the local node, waits directly without an RPC.
    future<> wait_for_table_raft_groups_on_all_hosts(table_id table, lowres_clock::time_point timeout);

    tablet_group_leader_cache& leader_cache() { return _leader_cache; }
};

/// A temporary, RAII-style handle to an active Raft group server instance,
/// used to safely submit commands or perform consistency barriers.
///
/// Holds the gate of the server's incarnation: its deletion waits for the
/// handle before destroying the raft::server. The server may still be aborted
/// meanwhile; operations then fail with raft::stopped_error.
///
/// Obtain via groups_manager::acquire_server() or try_acquire_server().
class raft_server {
private:
    groups_manager::raft_group_state& _state;
    gate::holder _holder;

    friend class groups_manager;

public:
    raft_server(groups_manager::raft_group_state& state, gate::holder holder);

    raft::server& server() const {
        return *_state.server;
    }

    // Can be null only after the table is dropped.
    lw_shared_ptr<table_request_stats> table_stats() const {
        return _state.metrics ? _state.metrics->request_stats() : nullptr;
    }

    // Possible results:
    //   timestamp_with_term - timestamp to use for a new mutation request
    //   raft::not_a_leader - this node is not a leader
    //   need_wait_for_leader - the caller needs to wait on the specified future and then retry `begin_mutate`
    struct timestamp_with_term {
        api::timestamp_type timestamp;
        raft::term_t term;
    };
    struct need_wait_for_leader {
        future<> future;
    };
    using begin_mutate_result = std::variant<timestamp_with_term, raft::not_a_leader, need_wait_for_leader>;
    begin_mutate_result begin_mutate(abort_source&);

    // Possible results:
    //   ok - this node is the leader, proceed with read_barrier() locally
    //   raft::not_a_leader - this node is not a leader, redirect to the leader
    //   need_wait_for_leader - the leader is unknown, the caller needs to wait and retry
    struct ok {};
    using begin_read_result = std::variant<ok, raft::not_a_leader, need_wait_for_leader>;
    begin_read_result begin_read(abort_source&);
};

} // namespace service::strong_consistency
