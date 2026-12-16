/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "groups_manager.hh"

#include "locator/tablets.hh"
#include "locator/tablet_sharder.hh"
#include "raft/raft.hh"
#include "service/migration_manager.hh"
#include "service/strong_consistency/state_machine.hh"
#include "service/strong_consistency/raft_groups_storage.hh"
#include "service/strong_consistency/raft_resize_tracker.hh"
#include "service/strong_consistency/serving_set.hh"
#include "gms/feature_service.hh"
#include "gms/gossiper.hh"
#include "service/raft/raft_rpc.hh"
#include "service/raft/raft_group0.hh"
#include "service/raft/raft_timeout.hh"
#include "service/raft/bounded_clock_adjtimex.hh"
#include "service/raft/bounded_clock_clockbound.hh"
#include "service/storage_proxy.hh"
#include "replica/database.hh"
#include "db/config.hh"
#include "db/system_keyspace.hh"
#include "service/topology_state_machine.hh"
#include "serializer_impl.hh"
#include "idl/strong_consistency/state_machine.dist.hh"
#include "idl/strong_consistency/state_machine.dist.impl.hh"
#include "idl/strong_consistency/groups_manager.dist.hh"
#include "service/strong_consistency/snapshot_state.hh"
#include "service/topology_guard.hh"
#include "sstables/sstable_directory.hh"
#include "sstables/sstables.hh"
#include "streaming/stream_blob.hh"
#include "utils/error_injection.hh"
#include "utils/exceptions.hh"
#include "utils/on_internal_error.hh"
#include <seastar/core/lowres_clock.hh>
#include <seastar/coroutine/parallel_for_each.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/coroutine/exception.hh>
#include <seastar/core/sleep.hh>
#include "utils/chain_abort_source.hh"
#include "utils/exponential_backoff_retry.hh"
#include "cql3/query_processor.hh"

#include <seastar/core/abort_source.hh>
#include <seastar/util/defer.hh>

namespace service::strong_consistency {

using namespace std::chrono_literals;

using namespace locator;

static logging::logger logger("sc_groups_manager");

// How long the tablet cleanup waits for the raft server of a group this node left to
// be torn down. Purely local: the deletion was scheduled when the stage that ended the
// membership was published, which the cleanup has already synchronized with, and no
// request holds the server by then, so all that's left is stopping it and erasing its row.
static constexpr auto group_teardown_timeout = std::chrono::seconds(60);

// Replicas whose priority lists disagree can hand the leadership back and forth. A
// replica which gains it more than this many times within the window withdraws the
// group's priority members for the hold, so that it keeps the leadership.
static constexpr size_t max_leadership_gains = 3;
static constexpr auto leadership_gains_window = std::chrono::minutes(1);
static constexpr auto priority_members_hold = std::chrono::minutes(5);

// How long the leader waits for a replica to report its applied seals.
static constexpr auto applied_seals_rpc_timeout = std::chrono::seconds(5);

// A group's data is sealed once seal_bytes were written since its last seal, or the oldest
// unsealed write is this old, and at most this many seals wait for promotion at a time.
static constexpr auto seal_interval = std::chrono::hours(1);
static constexpr size_t max_pending_seals = 4;
static constexpr auto seal_proposer_tick = std::chrono::minutes(1);

// Tests shorten the intervals, or lengthen the seal one to hold seals back.
static std::chrono::milliseconds injectable_interval(const char* name, std::chrono::milliseconds dflt) {
    return utils::get_local_injector().inject_parameter<int64_t>(name)
            .transform([] (int64_t ms) { return std::chrono::milliseconds(ms); })
            .value_or(dflt);
}

static raft::server_id to_server_id(host_id host_id) {
    return raft::server_id{host_id.uuid()};
};

// Tests may lengthen the tick interval via error injection so that any
// unwanted waiting on a raft tick becomes visible as a large delay.
static raft_ticker_type::duration get_tick_interval() {
    return utils::get_local_injector()
            .inject_parameter<int64_t>("strongly-consistent-raft-group-tick-interval-in-ms")
            .transform([](int64_t ms) { return raft_ticker_type::duration{std::chrono::milliseconds{ms}}; })
            .value_or(raft_tick_interval);
}

// The tablet map that names gid as the group of tablet, or null when the table was dropped,
// the tablet was renumbered by a resize, or the map names another group.
static const tablet_map* tablet_map_of_group(const tablet_metadata& tablets, global_tablet_id tablet, raft::group_id gid) {
    if (!tablets.has_tablet_map(tablet.table)) {
        return nullptr;
    }
    const auto& tmap = tablets.get_tablet_map(tablet.table);
    const bool named = tmap.has_raft_info() && tablet.tablet.value() < tmap.tablet_count()
            && tmap.get_tablet_raft_info(tablet.tablet).group_id == gid;
    return named ? &tmap : nullptr;
}

// The replicas of the tablet in its keyspace's preferred rack, or none if the keyspace
// has no preferred rack.
static std::vector<raft::server_id> preferred_leaders(const std::map<sstring, sstring>& preferred_rack,
        replica_set_view replicas, const locator::topology& topo) {
    std::vector<raft::server_id> preferred;
    if (preferred_rack.empty()) {
        return preferred;
    }
    replicas.for_each([&] (const locator::tablet_replica& replica) {
        const auto* node = topo.find_node(replica.host);
        if (!node) {
            return;
        }
        const auto it = preferred_rack.find(node->dc());
        if (it != preferred_rack.end() && it->second == node->rack()) {
            preferred.push_back(to_server_id(replica.host));
        }
    });
    return preferred;
}

class groups_manager::rpc_impl: public service::raft_rpc {
public:
    rpc_impl(raft_state_machine& sm, netw::messaging_service& ms,
             shared_ptr<raft::failure_detector> failure_detector,
             raft::group_id gid, raft::server_id my_id,
             lw_shared_ptr<raft_rpc::stats> shared_stats)
        : service::raft_rpc(sm, ms, std::move(failure_detector), gid, my_id, std::move(shared_stats))
    {
    }

    void on_configuration_change(raft::server_address_set add, raft::server_address_set del) override {
    }

    // Test-only: the leader hears nothing back from this follower, so the entries it
    // sends here are not committed while it needs this follower for a quorum, while
    // its failure detector, which does not go through raft, still sees it alive.
    void send_append_entries_reply(raft::server_id id, const raft::append_reply& reply) override {
        if (utils::get_local_injector().enter("sc_drop_append_entries_reply")) {
            return;
        }
        service::raft_rpc::send_append_entries_reply(id, reply);
    }

    // Raft sends a snapshot again at the next tick after a failure, and a follower which
    // can't take one now refuses at once. So a failure is held back for a second.
    future<raft::snapshot_reply> send_snapshot(raft::server_id id, const raft::install_snapshot& snap, abort_source& as) override {
        raft::snapshot_reply reply;
        std::exception_ptr ex;
        try {
            reply = co_await service::raft_rpc::send_snapshot(id, snap, as);
            if (reply.success) {
                co_return reply;
            }
        } catch (...) {
            ex = std::current_exception();
        }
        try {
            co_await sleep_abortable(1s, as);
        } catch (const sleep_aborted&) {
            // Raft checks the abort source itself.
        }
        if (ex) {
            co_return coroutine::exception(std::move(ex));
        }
        co_return reply;
    }
};

raft_server::raft_server(groups_manager::raft_group_state& state, gate::holder holder)
    : _state(state)
    , _holder(std::move(holder))
{
}

// conditional_variable::wait doesn't have an overload taking an abort_source.
// This is a temporary workaround until we extend the interface.
// See: scylladb/seastar#3292.
static future<> wait_with_abort_source(condition_variable& cv, abort_source& as) {
    if (as.abort_requested()) {
        return make_exception_future<>(as.abort_requested_exception_ptr());
    }

    auto sub = as.subscribe([&cv] noexcept { cv.broadcast(); });

    return cv.wait().then([&as, sub = std::move(sub)] {
        return as.abort_requested()
            ? make_exception_future<>(as.abort_requested_exception_ptr())
            : make_ready_future();
    });
}

// Test-only: emulate a named leader outside the serving set, as when a replica a tablet
// migration demoted leads for one commit. The real window is too short to hit.
static std::optional<raft::server_id> injected_stale_leader() {
    if (utils::get_local_injector().enter("sc_report_stale_leader")) {
        return raft::server_id{utils::UUID(0, 1)};
    }
    return std::nullopt;
}

// Test-only: shift the clock this replica takes its write timestamps from while it
// leads, so that tests can hand the leadership to a replica whose clock is behind.
static api::timestamp_type leader_clock_now() {
    return api::new_timestamp()
            + utils::get_local_injector().inject_parameter<int64_t>("sc_leader_timestamp_offset_us").value_or(0);
}

auto raft_server::begin_mutate(abort_source& as) -> begin_mutate_result {
    if (const auto stale_leader = injected_stale_leader()) {
        return raft::not_a_leader{*stale_leader};
    }
    const auto leader = _state.server->current_leader();
    if (!leader) {
        return need_wait_for_leader{_state.server->wait_for_leader(&as)};
    }
    if (leader != _state.server->id()) {
        return raft::not_a_leader{leader};
    }
    const auto term = _state.server->get_current_term();
    if (!_state.leader_info || _state.leader_info->term != term) {
        // We are the leader, but the leader_info_updater fiber hasn't processed
        // the state change yet (leader_info is either empty or stale).
        //
        // We must wait for the updater to catch up. It is safe to wait on
        // leader_info_cond because the updater fiber guarantees a broadcast
        // after every state change wake-up. This ensures we will not deadlock,
        // even if the raft server state changes again (e.g., we lose leadership)
        // before the updater gets a chance to run.
        return need_wait_for_leader{wait_with_abort_source(_state.leader_info_cond, as)};
    }
    if (utils::get_local_injector().enter("sc_begin_mutate_wait_for_leader")) {
        // Test-only: emulate a leader whose leader_info never becomes available,
        // so callers wait on leader_info_cond until their own deadline fires.
        return need_wait_for_leader{wait_with_abort_source(_state.leader_info_cond, as)};
    }
    const auto new_ts = std::max(leader_clock_now(), _state.leader_info->last_timestamp + 1);
    _state.leader_info->last_timestamp = new_ts;
    return timestamp_with_term{new_ts, term};
}

auto raft_server::begin_read(abort_source& as) -> begin_read_result {
    if (const auto stale_leader = injected_stale_leader()) {
        return raft::not_a_leader{*stale_leader};
    }
    const auto leader = _state.server->current_leader();
    if (!leader) {
        return need_wait_for_leader{_state.server->wait_for_leader(&as)};
    }
    if (leader != _state.server->id()) {
        return raft::not_a_leader{leader};
    }
    return ok{};
}

// Renewal and the deferred commit are checked once per tick, so a lease under
// this many ticks would be renewed on every tick.
static constexpr int64_t min_lease_ticks = 3;

// Above this a leader change stalls a group's writes for long enough to warn
// about: the new leader commits nothing until the deposed lease has expired.
static constexpr auto lease_duration_warn_threshold = std::chrono::seconds(8);

// The lease duration (Delta): the configured value, or, when it is 0, the Raft
// election timeout, the longest lease a crashed leader's successor never has
// to wait out, since it is elected only after that long.
static std::chrono::milliseconds lease_duration(const db::config& db_config) {
    const auto tick = std::chrono::duration_cast<std::chrono::milliseconds>(get_tick_interval());
    const auto configured = std::chrono::milliseconds(db_config.strong_consistency_lease_duration_in_ms());
    const auto delta = configured.count() ? configured : tick * raft::ELECTION_TIMEOUT.count();
    if (db_config.strong_consistency_enable_leases() && delta < tick * min_lease_ticks) {
        throw std::invalid_argument(fmt::format(
                "strong_consistency_lease_duration_in_ms must be at least {} raft ticks ({}ms) "
                "when strong_consistency_enable_leases is set, got {}ms",
                min_lease_ticks, (tick * min_lease_ticks).count(), delta.count()));
    }
    return delta;
}

groups_manager::groups_manager(netw::messaging_service& ms, 
        raft_group_registry& raft_gr, cql3::query_processor& qp,
        replica::database& db, service::migration_manager& mm, db::system_keyspace& sys_ks, gms::feature_service& features,
        gms::gossiper& gossiper, sharded<raft_resize_tracker>& resize_tracker)
    : _ms(ms)
    , _raft_gr(raft_gr)
    , _qp(qp)
    , _db(db)
    , _mm(mm)
    , _sys_ks(sys_ks)
    , _features(features)
    , _gossiper(gossiper)
    , _resize_tracker(resize_tracker.local())
{
    // Construct the selected LeaseGuard clock backend eagerly, but only when
    // leader leases are enabled: the clockbound backend's constructor throws
    // (failing node start) if the ClockBound shared-memory segment is missing
    // or unreadable, which must not happen when leases are off. The selected
    // source is fixed for the process lifetime (MustRestart config option).
    // With leases off the clock only measures elapsed time, which a leader
    // uses to wait out a lease a deposed leader left (see
    // raft::server::configuration::leaseguard_configuration::enabled), so it is
    // adjtimex regardless of the selected source.
    const auto& db_config = _db.get_config();
    _lease_duration = lease_duration(db_config);
    if (db_config.strong_consistency_enable_leases()) {
        using source = db::lease_clock_source_t::source;
        const char* backend_name = nullptr;
        switch (db_config.strong_consistency_lease_clock_source()) {
        case source::adjtimex:
            _bounded_clock = std::make_unique<service::bounded_clock_adjtimex>();
            backend_name = "adjtimex";
            break;
        case source::clockbound:
            _bounded_clock = std::make_unique<service::bounded_clock_clockbound>();
            backend_name = "clockbound";
            break;
        }
        // Log once per node (not once per shard) now that the backend has been
        // successfully constructed, so the line records a backend that is in use.
        // A clockbound constructor that throws (no readable segment) propagates
        // and fails node start.
        if (this_shard_id() == 0) {
            logger.info("LeaseGuard leader leases enabled; using '{}' bounded-clock backend "
                        "(lease duration {}ms)", backend_name, _lease_duration.count());
            if (_lease_duration > lease_duration_warn_threshold) {
                logger.warn("LeaseGuard lease duration {}ms is above {}ms: after every leader change "
                            "a group's writes stall for up to the lease duration",
                            _lease_duration.count(),
                            std::chrono::duration_cast<std::chrono::milliseconds>(lease_duration_warn_threshold).count());
            }
        }
    } else {
        _bounded_clock = std::make_unique<service::bounded_clock_adjtimex>();
        if (this_shard_id() == 0) {
            logger.info("LeaseGuard leader leases disabled");
        }
    }

    init_messaging_service();
}

future<std::pair<raft::server*, raft_groups_storage*>> groups_manager::start_raft_group(global_tablet_id tablet,
        raft::group_id group_id,
        token_metadata_ptr tm,
        lw_shared_ptr<raft::server_stats> server_stats,
        lw_shared_ptr<raft_rpc::stats> rpc_stats,
        lw_shared_ptr<state_machine_stats> apply_stats,
        std::vector<raft::server_id> priority_members,
        lw_shared_ptr<replica::table> table,
        recovered_raft_log recovered)
{
    const auto my_id = to_server_id(tm->get_my_id());
    const auto this_replica = locator::tablet_replica{
        .host = tm->get_my_id(),
        .shard = this_shard_id(),
    };

    co_await utils::get_local_injector().inject("sc_start_raft_group_pause",
            utils::wait_for_message(std::chrono::minutes(1)));

    auto* commitlog = _db.commitlog();
    SCYLLA_ASSERT(commitlog);

    // The group writes its raft log to the database's commitlog, and the flushes of the
    // table's memtables release the log's segments through the commitlog of the table. A
    // table of a strongly consistent keyspace always has one, whatever enable_commitlog
    // and enable_in_memory_data_store say (see database::make_keyspace_config()).
    if (table->commitlog() != commitlog) {
        on_internal_error(logger, format("start_raft_group(): tablet {}, group id {}: table {}.{} does not use "
                "the database's commitlog", tablet, group_id, table->schema()->ks_name(), table->schema()->cf_name()));
    }

    const auto replayed_entries = recovered.entries.size();
    if (logger.is_enabled(log_level::debug)) {
        logger.debug("Starting the raft group of tablet {}, group id {}, with {} replayed commitlog entries, indexes {}.",
                tablet, group_id, recovered.entries.size(),
                recovered.entries.empty() ? std::string("none")
                        : fmt::format("{} to {}", recovered.entries.front()->idx, recovered.entries.back()->idx));
    }

    auto storage = std::make_unique<raft_groups_storage>(_qp, _db, group_id, my_id, this_shard_id(),
        *commitlog, tablet.table, std::move(recovered),
        [this] { _seal_proposer.request_seal(); });

    auto state_machine = make_state_machine(tablet.table, group_id, _db, _mm, _sys_ks, _ms, *storage, _resize_tracker, std::move(apply_stats));

    auto& state_machine_ref = *state_machine;
    auto rpc = std::make_unique<rpc_impl>(state_machine_ref, _ms, _raft_gr.failure_detector(), group_id, my_id,
        std::move(rpc_stats));
    // Keep a reference to a specific RPC class.
    auto& rpc_ref = *rpc;

    // Store the initial configuration if this is the first time we create this group
    // on this node
    const auto snapshot = co_await storage->load_snapshot_descriptor();
    // The table may be gone: a DROP TABLE removes it before the deletion of the group is
    // scheduled, and that waits for this start to finish.
    if (const auto table = _db.get_tables_metadata().get_table_if_exists(tablet.table)) {
        // The repair history is not persisted.
        if (const auto& promoted = storage->promoted_seal()) {
            record_promoted_seal(*table, group_id, promoted->ts);
        }
        // Replay skips the state machine, so count the writes it put back as unsealed when
        // the table holds a change stamped the newest seal's timestamp or above. Their size
        // is unknown.
        // Only while this shard hosts the group: the table has its data then, see
        // leader_info_updater(). Nothing suspends between the check and the call.
        const auto it = _raft_groups.find(group_id);
        if (it != _raft_groups.end() && it->second.has_tablet
                && table->get_max_timestamp_for_tablet(group_id) >= storage->newest_seal_timestamp()) {
            storage->note_write(0);
        }
    }
    if (!snapshot.id) {
        // Replayed entries always come with the group's row. Commitlog replay hands over
        // entries only for a group that has a row, and never those of a stay of the
        // tablet on this shard that ended before the node started: it skips the batches
        // written before the tablet's last cleanup. After replay, every erase of the row
        // drops the replayed entries first, or follows the group's start, which took them.
        if (replayed_entries != 0) {
            on_internal_error(logger, format("start_raft_group(): tablet {}, group id {}: commitlog replay "
                    "left {} entries for a group that has no row in system.raft_groups",
                    tablet, group_id, replayed_entries));
        }
        const auto& tablet_map = tm->tablets().get_tablet_map(tablet.table);
        const auto& tablet_info = tablet_map.get_tablet_info(tablet.tablet);
        const auto* trinfo = tablet_map.get_tablet_transition_info(tablet.tablet);
        const bool is_joining_replica = trinfo && !locator::contains(tablet_info.replicas, this_replica);

        if (is_joining_replica) {
            logger.debug("Bootstrapping the raft group of tablet {}, group id {}, as a joining replica with an empty configuration.",
                    tablet, group_id);
            raft::configuration configuration;
            co_await storage->bootstrap(std::move(configuration), false);
        } else {
            raft::configuration configuration;
            configuration.current.reserve(tablet_info.replicas.size());
            for (const auto& r: tablet_info.replicas) {
                configuration.current.emplace(raft::server_address{to_server_id(r.host), {}},
                    raft::is_voter::yes);
            }
            logger.debug("Bootstrapping the raft group of tablet {}, group id {}, with the initial configuration {}.",
                    tablet, group_id, configuration);
            co_await storage->bootstrap(std::move(configuration), false);
        }
    }

    auto& persistence_ref = *storage;
    auto config = raft::server::configuration {
        // Snapshotting is not implemented yet for strong consistency,
        // so effectively disable periodic snapshotting.
        // TODO: Revert after snapshots are implemented
        .snapshot_threshold = std::numeric_limits<size_t>::max(),
        .snapshot_threshold_log_size = _raft_snapshot_threshold_log_size,
        .snapshot_trailing = _raft_snapshot_trailing,
        .snapshot_trailing_size = _raft_snapshot_trailing_size,
        .max_log_size = _raft_max_log_size,
        .enable_forwarding = false,
        .max_command_size = _raft_max_command_size,
        // A stopped fiber leaves the group voting and acking without applying, and a
        // committed entry cannot be skipped, so the node goes down instead.
        .on_background_error = [tablet, group_id](std::exception_ptr e) {
            on_fatal_internal_error(logger,
                ::format("table {}, tablet {} raft group {} background error {}",
                    tablet.table, tablet.tablet, group_id, e));
        },
        .tag = format("sc-{}", group_id),
        // Spread initial tablet-group leadership across nodes: derive the
        // fast-bootstrap leader choice from the group id so that different
        // groups pick different replicas instead of all electing the
        // smallest-id node (which would concentrate load on one node when a
        // table starts with many tablets).
        .fast_bootstrap_seed = std::hash<raft::group_id>()(group_id),
        .priority_members = std::move(priority_members)
    };

    // LeaseGuard leader leases. Off by default: leases require synchronized
    // clocks on all nodes; when enabled, the leader serves local linearizable
    // reads while its lease is valid and defers committing after a leadership
    // change until the previous lease has expired. Configured with leases off
    // too, so that a leader still waits out a lease a deposed leader with
    // leases on left, which lets leases be enabled or disabled one node at a
    // time. The clock is owned by this manager (per shard) and outlives the
    // server.
    SCYLLA_ASSERT(_bounded_clock);
    config.leaseguard = raft::server::configuration::leaseguard_configuration {
        .delta = _lease_duration,
        .clock = *_bounded_clock,
        .enabled = _db.get_config().strong_consistency_enable_leases(),
    };

    auto server = raft::create_server(my_id, std::move(rpc), std::move(state_machine),
            std::move(storage), _raft_gr.failure_detector(), config, std::move(server_stats));
    auto& server_ref = *server;

    // initialize the corresponding timer to tick the raft server instance
    auto ticker = std::make_unique<raft_ticker_type>([srv = server.get()] { srv->tick(); });

    co_await _raft_gr.start_server_for_group(raft_server_for_group {
        .gid = group_id,
        .server = std::move(server),
        .ticker = std::move(ticker),
        .rpc = rpc_ref,
        .persistence = persistence_ref,
        .state_machine = state_machine_ref,
        .default_op_timeout_in_ms = utils::updateable_value<uint32_t>(60000)
    }, get_tick_interval());
    co_return std::pair{&server_ref, &persistence_ref};
}

// The scan runs on all shards, like at start: a shard handles only the sstables
// whose generation maps to it.
future<> groups_manager::delete_sstables_to_delete(raft::group_id id, table_id table) {
    const auto row = co_await raft_groups_storage::load_descriptor(_qp, id, this_shard_id());
    if (!row || row->sstables_to_delete.empty() || !_db.column_family_exists(table)) {
        co_return;
    }
    const auto& to_delete = row->sstables_to_delete;
    sharded<sstables::sstable_directory> dir;
    // Fails if the table is being dropped and is gone from some shard already.
    co_await dir.start(sharded_parameter([&db = _db.container(), table] { return std::ref(db.local().find_column_family(table)); }),
            sstables::sstable_state::normal, default_io_error_handler_gen());
    std::exception_ptr ex;
    try {
        co_await dir.invoke_on_all(&sstables::sstable_directory::scan_sstable_dir);
        co_await dir.invoke_on_all([&to_delete] (sstables::sstable_directory& d) {
            return d.process_sstable_dir({ .sstables_to_delete = &to_delete, .only_sstables_to_delete = true });
        });
    } catch (...) {
        ex = std::current_exception();
    }
    co_await dir.stop();
    if (ex) {
        std::rethrow_exception(std::move(ex));
    }
}

void groups_manager::schedule_raft_group_deletion(raft::group_id id, raft_group_state& state,
        group_deletion_reason reason) {
    if (state.gate->is_closed()) {
        return;
    }
    logger.info("schedule_raft_group_deletion(): group id {}: scheduling", id);

    // Close the gate synchronously so state.gate->is_closed() flips immediately
    // and a concurrent schedule_raft_group_deletion() for the same group bails
    // out at the guard above. Closing inside the operation instead would let a
    // second deletion slip past the guard, and both would call gate::close() on
    // the same gate - the second call aborts the process.
    //
    // close() doesn't block here; the operation waits for the gate below. The
    // gate won't drain until all holders are released, but in-flight writes may
    // be stuck in add_entry awaiting a quorum that will never come (other nodes
    // already destroyed their servers). Aborting the raft server releases those
    // holders by making the stuck operations throw raft::stopped_error.
    auto gate_fut = state.gate->close();
    logger.debug("schedule_raft_group_deletion(): group id {}: gate close initiated, {} holders", id, state.gate->get_count());

    chain_control_op(state, id, [this, &state, id, reason, g = state.gate, gate_fut = std::move(gate_fut)] () mutable -> future<> {
        logger.debug("schedule_raft_group_deletion(): group id {}: starting", id);

        co_await _raft_gr.abort_server(id);
        // Nobody else wakes the seal proposer if it waits for this replica to be ready to lead.
        state.leader_info_cond.broadcast();
        logger.debug("schedule_raft_group_deletion(): group id {}: server aborted", id);

        co_await utils::get_local_injector().inject("sc_raft_group_deletion_pause",
                utils::wait_for_message(std::chrono::minutes(1)));

        // The server is aborted, so nothing can append to this group any more,
        // which release_all() requires. Without release_all() the references are
        // not dropped when the persistence is destroyed below: its destructor
        // detaches them, so the segments stay on disk and the next start replays
        // the group's log. Clearing the pointer keeps the flush handler out of the
        // persistence before the raft::server that owns it destroys it.
        if (reason == group_deletion_reason::tablet_left) {
            state.storage->release_all();
        }
        state.storage = nullptr;

        co_await std::move(gate_fut);
        logger.debug("schedule_raft_group_deletion(): group id {}: gate closed", id);

        co_await std::move(state.leader_info_updater);

        if (state.metrics) {
            state.metrics->remove_server(*state.server);
            state.metrics = nullptr;
        }
        _raft_gr.destroy_server(id);
        state.server = nullptr;
        // The hold is for the server which bounced; a restarted one starts clean.
        state.priority_members_hold.cancel();
        state.leadership_gains.clear();
        logger.info("schedule_raft_group_deletion(): raft server for group id {} is destroyed", id);

        // The group's part in its resize, if any: a parent's whole state, or a child's mapping.
        _resize_tracker.erase_group(id);
        // We erase the persisted state while the group is still in _raft_groups, which is what
        // stop_shard() waits for. A failed erase is fatal, like any failure of a control
        // operation (see chain_control_op()): nothing repeats this erase, and a row left behind
        // would make the group read as bootstrapped.
        if (reason == group_deletion_reason::tablet_left) {
            // The row holds the group's list of sstables to delete, so delete them before it goes.
            try {
                co_await delete_sstables_to_delete(id, state.tablet.table);
            } catch (...) {
                logger.warn("group id {}: failed to delete the sstables on its list: {}", id, std::current_exception());
            }
            co_await raft_groups_storage::erase_persisted_state(_qp, id, this_shard_id());
        }
        // A start queued behind us, with a new gate, keeps the entry and bootstraps the group afresh.
        if (state.gate.get() == g.get() && _raft_groups.erase(id) != 1) {
            on_internal_error(logger, format("raft group {} is already deleted", id));
        }
    });
}

void groups_manager::maybe_reset_priority_members(raft_group_state& state, raft::group_id gid) {
    const auto now = lowres_clock::now();
    auto& gains = state.leadership_gains;
    while (!gains.empty() && now - gains.front() > leadership_gains_window) {
        gains.pop_front();
    }
    gains.push_back(now);
    if (gains.size() <= max_leadership_gains || state.priority_members_hold.armed()) {
        return;
    }
    const auto hold = utils::get_local_injector().inject_parameter<int64_t>("sc_priority_members_hold_ms")
            .transform([] (int64_t ms) { return lowres_clock::duration(std::chrono::milliseconds(ms)); })
            .value_or(priority_members_hold);
    logger.warn("group {}: this replica gained the leadership {} times within {}s, ignoring the preferred leaders for {}s",
            gid, gains.size(), std::chrono::duration_cast<std::chrono::seconds>(leadership_gains_window).count(),
            std::chrono::duration_cast<std::chrono::seconds>(hold).count());
    gains.clear();
    state.priority_members_hold.set_callback([&state, gid] {
        // A queued deletion cancels the hold, so the chained push can't run after it.
        if (state.gate->is_closed()) {
            return;
        }
        chain_control_op(state, gid, [&state] {
            state.server->set_priority_members(state.effective_priority_members());
            return make_ready_future<>();
        });
    });
    state.priority_members_hold.arm(hold);
    state.server->set_priority_members({});
}

void groups_manager::chain_control_op(raft_group_state& state, raft::group_id id,
        noncopyable_function<future<>()> op, std::source_location loc) {
    state.server_control_op = futurize_invoke([&state, id, op = std::move(op), loc](this auto) -> future<> {
        co_await state.server_control_op.get_future();
        auto f = co_await coroutine::as_future(futurize_invoke(op));
        if (f.failed()) {
            utils::on_fatal_internal_error(format("{}({}:{}) `{}`: raft group {}: control operation failed: {:t}",
                    loc.file_name(), loc.line(), loc.column(), loc.function_name(), id, f.get_exception()));
        }
    });
}

std::optional<raft_server> groups_manager::try_acquire_server(raft_group_state& state) {
    // No preemption between the checks, see raft_group_state.
    auto h = state.gate->try_hold();
    if (!h || !state.server_control_op.available()) {
        return std::nullopt;
    }
    SCYLLA_ASSERT(state.server);
    return raft_server(state, std::move(*h));
}

static table_metrics::reporting table_metrics_reporting(const db::config& cfg) {
    if (cfg.enable_keyspace_column_family_metrics()) {
        return table_metrics::reporting::per_shard;
    }
    if (cfg.enable_node_aggregated_table_metrics()) {
        return table_metrics::reporting::per_node;
    }
    return table_metrics::reporting::none;
}

table_metrics& groups_manager::get_table_metrics(const schema& s) {
    return _table_metrics.try_emplace(std::make_pair(s.ks_name(), s.cf_name()), s.ks_name(), s.cf_name(),
        table_metrics_reporting(_db.get_config())).first->second;
}

void groups_manager::register_seal_boundaries_provider(replica::table& t) {
    t.set_seal_boundaries_provider([this] (raft::group_id id) {
        return seal_boundaries_for(id);
    });
}

std::optional<replica::seal_boundaries> groups_manager::seal_boundaries_for(raft::group_id id) const {
    const auto it = _raft_groups.find(id);
    if (it == _raft_groups.end() || !it->second.storage) {
        return std::nullopt;
    }
    const auto& storage = *it->second.storage;
    const auto promoted = storage.promoted_seal() ? storage.promoted_seal()->ts : api::min_timestamp;
    return replica::seal_boundaries{promoted, storage.newest_seal_timestamp()};
}

void groups_manager::drop_dropped_tables_metrics() {
    std::erase_if(_table_metrics, [this] (const auto& entry) {
        return !_db.has_schema(entry.first.first, entry.first.second);
    });
}

void groups_manager::schedule_raft_groups_deletion(group_deletion_reason reason) {
    const bool shutdown = reason == group_deletion_reason::node_shutdown;
    for (auto it = _raft_groups.begin(); it != _raft_groups.end(); ) {
        const auto next = std::next(it);
        auto& [group_id, group_state] = *it;
        if (shutdown || !group_state.has_tablet) {
            if (!group_state.gate->is_closed()) {
                logger.debug("Deleting raft group {} because {}.", group_id,
                        shutdown ? "the node is shutting down" : "its tablet left this shard, a resize replaced it, or its table was dropped");
            }
            schedule_raft_group_deletion(group_id, group_state, reason);
        }
        it = next;
    }
}

future<> groups_manager::wait_for_groups_to_start(lowres_clock::time_point timeout) {
    while (!_starting_groups.empty()) {
        auto& state = _starting_groups.front();
        co_await state.server_control_op.get_future(timeout); // the state is unlinked when this completes
    }
}

future<> groups_manager::wait_for_group_deletion(raft::group_id group_id) {
    const auto it = _raft_groups.find(group_id);
    if (it == _raft_groups.end()) {
        co_return;
    }
    if (it->second.gate && !it->second.gate->is_closed()) {
        on_internal_error(logger, format("wait_for_group_deletion({}): the raft group is running and not being deleted",
                group_id));
    }
    logger.debug("wait_for_group_deletion({}): waiting for the raft server to be torn down", group_id);
    auto drained = co_await coroutine::as_future(it->second.server_control_op.get_future(
            lowres_clock::now() + group_teardown_timeout));
    if (drained.failed()) {
        drained.ignore_ready_future();
        co_await coroutine::return_exception(std::runtime_error(format(
                "wait_for_group_deletion({}): the raft server was not torn down before the deadline", group_id)));
    }
}

future<groups_manager::applied_seal_per_group> groups_manager::get_applied_seals(const tablet_per_group& groups) const {
    const auto tm = _db.get_token_metadata_ptr();
    applied_seal_per_group res;
    res.reserve(groups.size());
    for (const auto& [gid, tablet] : groups) {
        co_await coroutine::maybe_yield();
        // This shard's map may be a version past the one the caller checked the group against.
        if (!tablet_map_of_group(tm->tablets(), tablet, gid)) {
            continue;
        }
        // Not the newest data: promotion picks among the seals, so it would not change the choice,
        // and a replica with no seals yet, such as a pending one before its snapshot transfer,
        // holds the promotion back.
        if (const auto it = _raft_groups.find(gid); it != _raft_groups.end() && it->second.storage) {
            res[gid] = it->second.storage->newest_applied_seal();
        }
    }
    co_return res;
}

future<std::unordered_map<raft::group_id, api::timestamp_type>> groups_manager::min_applied_seals() {
    const auto tm = _db.get_token_metadata_ptr();
    const auto my_host = tm->get_my_id();
    const auto fence = service::fencing_token{tm->get_version()};

    std::unordered_map<raft::group_id, std::vector<host_id>> replicas_of;
    std::unordered_map<host_id, tablet_per_group> host_groups;
    for (auto& [gid, state] : _raft_groups) {
        const auto& tablet = state.tablet;
        if (!state.has_tablet || !state.leader_info || !state.storage || state.storage->seals().empty()) {
            continue;
        }
        // Only the groups the tablet map names: the children of a resize are promoted once the
        // finalization makes them tablets, which table::seal_boundaries_for() relies on.
        if (!tablet_map_of_group(tm->tablets(), tablet, gid)) {
            continue;
        }
        const auto srv = try_acquire_server(state);
        if (!srv) {
            continue;
        }
        // The members of the group, from its raft configuration rather than from the tablet map,
        // which may be stale here, and which keeps a leaving replica past the stage it leaves the
        // group at.
        auto& hosts = replicas_of[gid];
        for (const auto& member : srv->server().get_configuration().current) {
            const auto host = host_id{member.addr.id.uuid()};
            hosts.push_back(host);
            host_groups[host].emplace(gid, tablet);
        }
    }

    std::unordered_map<host_id, applied_seal_per_group> host_seals;
    co_await coroutine::parallel_for_each(host_groups, [&] (auto& entry) -> future<> {
        auto& [host, groups] = entry;
        try {
            if (host == my_host) {
                host_seals[host] = co_await get_applied_seals(groups);
                co_return;
            }
            abort_on_expiry aoe(lowres_clock::now() + applied_seals_rpc_timeout);
            const auto stop_sub = utils::chain_abort_source(aoe.abort_source(), _as);
            host_seals[host] = co_await ser::groups_manager_rpc_verbs::send_get_local_applied_seals(&_ms, host,
                    aoe.abort_source(), to_server_id(host), fence, groups);
        } catch (...) {
            logger.debug("min_applied_seals(): no answer from {}: {}", host, std::current_exception());
        }
    });

    const auto applied = [&] (host_id host, raft::group_id gid) -> std::optional<api::timestamp_type> {
        const auto answer = host_seals.find(host);
        if (answer == host_seals.end()) {
            return std::nullopt;
        }
        const auto ts = answer->second.find(gid);
        return ts == answer->second.end() ? std::nullopt : std::optional(ts->second);
    };
    std::unordered_map<raft::group_id, api::timestamp_type> res;
    for (const auto& [gid, hosts] : replicas_of) {
        std::optional<api::timestamp_type> min_ts = api::max_timestamp;
        for (const auto host : hosts) {
            const auto ts = applied(host, gid);
            if (!ts) {
                min_ts.reset();
                break;
            }
            min_ts = std::min(*min_ts, *ts);
        }
        if (min_ts) {
            res[gid] = *min_ts;
        }
        co_await coroutine::maybe_yield();
    }
    co_return res;
}

void groups_manager::init_messaging_service() {
    ser::groups_manager_rpc_verbs::register_wait_for_raft_groups_to_start(&_ms,
        [this] (rpc::opt_time_point timeout, raft::server_id dst_id, table_id table) -> future<> {
            if (_raft_gr.get_my_raft_id() != dst_id) {
                throw raft_destination_id_not_correct{_raft_gr.get_my_raft_id(), dst_id};
            }
            logger.debug("Received a request to wait for the raft groups of table {} to start.", table);
            co_await _mm.get_group0_barrier().trigger(_as);
            co_await container().invoke_on_all([timeout] (groups_manager& gm) {
                return gm.wait_for_groups_to_start(*timeout);
            });
        }
    );
    ser::groups_manager_rpc_verbs::register_wait_for_snapshot_transfer(&_ms,
        [this] (rpc::opt_time_point timeout, raft::server_id dst_id, locator::global_tablet_id tablet,
                raft::group_id group_id, unsigned shard, service::session_id session, sstring stage) {
            return handle_migration_rpc("wait_for_snapshot_transfer", timeout, dst_id, tablet, group_id, shard, session,
                    std::move(stage), &groups_manager::wait_for_snapshot_transfer);
        }
    );
    ser::groups_manager_rpc_verbs::register_sync_raft_group_config(&_ms,
        [this] (rpc::opt_time_point timeout, raft::server_id dst_id, locator::global_tablet_id tablet,
                raft::group_id group_id, unsigned shard, service::session_id session, sstring stage) {
            return handle_migration_rpc("sync_raft_group_config", timeout, dst_id, tablet, group_id, shard, session,
                    std::move(stage), &groups_manager::sync_raft_group_config);
        }
    );
    ser::groups_manager_rpc_verbs::register_truncate_strongly_consistent_tablet(&_ms,
        [this] (raft::server_id dst_id, table_id table, raft::group_id group_id, unsigned shard,
                utils::UUID request_id, service::frozen_topology_guard frozen_guard) -> future<bool> {
            if (_raft_gr.get_my_raft_id() != dst_id) {
                throw raft_destination_id_not_correct{_raft_gr.get_my_raft_id(), dst_id};
            }
            if (shard >= this_smp_shard_count()) {
                throw std::runtime_error(format("truncate_strongly_consistent_tablet(table {}, group {}): shard {} out of range",
                        table, group_id, shard));
            }
            co_return co_await container().invoke_on(shard, [table, group_id, request_id, frozen_guard] (groups_manager& gm) {
                return gm.truncate_tablet_group(table, group_id, request_id, frozen_guard);
            });
        }
    );
    ser::groups_manager_rpc_verbs::register_get_local_applied_seals(&_ms,
        [this] (raft::server_id dst_id, service::fencing_token fence, tablet_per_group groups) -> future<applied_seal_per_group> {
            if (_raft_gr.get_my_raft_id() != dst_id) {
                throw raft_destination_id_not_correct{_raft_gr.get_my_raft_id(), dst_id};
            }
            const auto tm = _db.get_token_metadata_ptr();
            const auto my_host = tm->get_my_id();
            if (auto stale = _qp.proxy().check_fence(fence, my_host); stale) {
                throw std::move(*stale);
            }

            // The fence keeps the caller's view of the tablets at most one version behind ours.
            // A group is left out of the answer when its table was dropped meanwhile, when its
            // tablet was renumbered by a resize, or when its replica has just left this host.
            applied_seal_per_group result;
            std::unordered_map<shard_id, tablet_per_group> by_shard;
            for (const auto& [gid, tablet] : groups) {
                co_await coroutine::maybe_yield();
                const auto* tmap = tablet_map_of_group(tm->tablets(), tablet, gid);
                if (!tmap) {
                    continue;
                }
                if (const auto shard = locator::get_shard_for_reads(*tmap, tablet.tablet, my_host)) {
                    by_shard[*shard].emplace(gid, tablet);
                }
            }

            co_await coroutine::parallel_for_each(by_shard, [&] (this auto, const auto& entry) -> future<> {
                const auto& [shard, local_groups] = entry;
                auto seals = co_await container().invoke_on(shard, [&local_groups] (groups_manager& gm) -> future<foreign_ptr<std::unique_ptr<applied_seal_per_group>>> {
                    co_return make_foreign(std::make_unique<applied_seal_per_group>(co_await gm.get_applied_seals(local_groups)));
                });
                for (const auto& [gid, ts] : *seals) {
                    result[gid] = ts;
                    co_await coroutine::maybe_yield();
                }
            });
            co_return result;
        }
    );
    ser::groups_manager_rpc_verbs::register_stream_group_snapshot(&_ms,
        [this] (raft::server_id dst_id, snapshot_request req) -> future<snapshot_state> {
            if (_raft_gr.get_my_raft_id() != dst_id) {
                throw raft_destination_id_not_correct{_raft_gr.get_my_raft_id(), dst_id};
            }
            // The request names no tablet: a resize renumbers the tablets, and no topology
            // session covers the request. So the shards are asked for the group.
            const auto has_group = co_await container().map([gid = req.group_id] (groups_manager& gm) {
                return gm._raft_groups.contains(gid);
            });
            const auto shard = std::ranges::find(has_group, true) - has_group.begin();
            if (shard == std::ssize(has_group)) {
                throw std::runtime_error(fmt::format("group {}: this host has no replica of that group", req.group_id));
            }
            auto state = co_await container().invoke_on(shard, [req] (groups_manager& gm) -> future<foreign_ptr<std::unique_ptr<snapshot_state>>> {
                co_return make_foreign(std::make_unique<snapshot_state>(co_await gm.stream_group_snapshot(req)));
            });
            co_return *state;
        }
    );
}

future<> groups_manager::uninit_messaging_service() {
    return ser::groups_manager_rpc_verbs::unregister(&_ms);
}

future<bool> groups_manager::truncate_tablet_group(table_id table, raft::group_id gid, utils::UUID request_id,
        service::frozen_topology_guard frozen_guard) {
    // Throws if the session is not open on this shard; the caller sees an RPC error. While it is
    // open, this shard follows the tablet map by which the topology coordinator chose it, so the
    // group is here.
    topology_guard guard(frozen_guard);

    // Ends the call when the session closes or the manager stops, whichever comes first. No
    // timeout of its own. The raft calls below are aborted by it too.
    abort_source as;
    const auto session_sub = utils::chain_abort_source(as, guard.abort_source());
    const auto stop_sub = utils::chain_abort_source(as, _as);

    try {
        // Refuses the call if the manager is stopping or the table was dropped, which are the two
        // ways in which the group can be gone here. Any other way is an internal error there.
        // Waits for the server if it is still starting.
        auto srv = co_await acquire_server(table, gid, as);

        while (true) {
            auto disposition = srv.begin_mutate(as);
            if (std::holds_alternative<raft::not_a_leader>(disposition)) {
                logger.debug("truncate_strongly_consistent_tablet: group {} is not led by this replica", gid);
                co_return false;
            }
            if (auto* wait_for_leader = std::get_if<raft_server::need_wait_for_leader>(&disposition)) {
                co_await std::move(wait_for_leader->future);
                continue;
            }
            const auto& ts_with_term = std::get<raft_server::timestamp_with_term>(disposition);

            // No suspension between begin_mutate() and add_entry(), see coordinator::mutate().
            raft::command raft_cmd;
            ser::serialize(raft_cmd, raft_command{.change = truncate_command{
                .truncated_at = ts_with_term.timestamp,
                .request_id = request_id,
            }});
            logger.info("truncate_strongly_consistent_tablet: group {}: adding a truncate at {} by request {}, term {}",
                    gid, ts_with_term.timestamp, request_id, ts_with_term.term);
            auto res = co_await coroutine::as_future(
                    srv.server().add_entry(std::move(raft_cmd), raft::wait_type::committed, &as));
            if (!res.failed()) {
                co_return true;
            }

            auto ex = res.get_exception();
            if (try_catch<raft::not_a_leader>(ex) || try_catch<raft::dropped_entry>(ex)) {
                logger.debug("truncate_strongly_consistent_tablet: group {}: add_entry failed with {}, retrying", gid, ex);
                continue;
            }
            if (try_catch<raft::commit_status_unknown>(ex)) {
                // Maybe committed. The retry carries the same request id, so a second entry is a no-op.
                logger.debug("truncate_strongly_consistent_tablet: group {}: the commit status of the truncate is unknown, asking for a retry", gid);
                co_return false;
            }
            // return_exception_ptr() fails the call without passing through the catch below, so
            // the check for a stopping manager is made here as well.
            if (!_as.abort_requested()) {
                co_await coroutine::return_exception_ptr(std::move(ex));
            }
            break;
        }
    } catch (...) {
        if (!_as.abort_requested()) {
            throw;
        }
    }
    // A replica which is shutting down, before the call or during it, leaves the truncate to the
    // other replicas, like one which does not lead the group. An RPC error would have the topology
    // coordinator log a warning on every retry until this node is seen dead. If add_entry() was
    // aborted, the entry may have been committed, and a retry carries the same request id.
    logger.debug("truncate_strongly_consistent_tablet: group {}: the manager is stopping", gid);
    co_return false;
}

future<> groups_manager::wait_for_table_raft_groups_on_all_hosts(table_id table, lowres_clock::time_point timeout) {
    auto& cf = _db.find_column_family(table);
    auto erm = cf.get_effective_replication_map();
    auto& tmap = erm->get_token_metadata().tablets().get_tablet_map(table);
    if (!tmap.has_raft_info()) {
        on_internal_error(logger, format("Table {} does not have raft info", table));
    }

    std::unordered_set<locator::host_id> hosts;
    for (const auto& tablet_info : tmap.tablets()) {
        for (const auto& replica : tablet_info.replicas) {
            hosts.insert(replica.host);
        }
        co_await coroutine::maybe_yield();
    }

    logger.debug("wait_for_table_raft_groups_on_all_hosts: waiting for raft groups to start on {} hosts", hosts.size());

    const auto my_id = erm->get_token_metadata().get_my_id();
    auto live_members = _gossiper.get_live_members();

    co_await coroutine::parallel_for_each(hosts, [&](locator::host_id host) -> future<> {
        if (host == my_id) {
            co_await container().invoke_on_all([timeout](groups_manager& gm) {
                return gm.wait_for_groups_to_start(timeout);
            });
        } else if (live_members.contains(host)) {
            auto dst = raft::server_id(host.uuid());
            try {
                co_await ser::groups_manager_rpc_verbs::send_wait_for_raft_groups_to_start(
                        &_ms, host, timeout, dst, table);
            } catch (...) {
                static thread_local logger::rate_limit rate_limit{std::chrono::seconds(5)};
                logger.log(log_level::warn, rate_limit,
                    "wait_for_table_raft_groups_on_all_hosts: failed to complete on node {}: {}",
                    host, std::current_exception());
            }
        }
    });
}

future<> groups_manager::leader_info_updater(raft_group_state& state, table_id table, raft::group_id gid) {
    try {
        const auto schema = _db.find_schema(table);
        const auto server_id = state.server->id();

        while (true) {
            const auto current_term = state.server->get_current_term();
            const auto current_leader = state.server->current_leader();
            logger.trace("The raft group of table {}, group id {}, is in term {} with leader {}.",
                table, gid, current_term, current_leader);

            // The only priority member of a child of a resize is the leader of its parent, and the
            // fiber wakes up whenever this replica learns of a new leader of the parent. We set it on
            // every pass, not only when the leader differs from the one we set last, because
            // update() sets it too. set_priority_members() skips a list which did not change.
            for (const auto child_gid : _resize_tracker.get_children(gid)) {
                // A child's deletion can complete ahead of its parent's, which erases its state.
                if (const auto it = _raft_groups.find(child_gid); it != _raft_groups.end()) {
                    set_priority_members(it->second, child_gid,
                            current_leader ? std::vector{current_leader} : std::vector<raft::server_id>{});
                }
            }

            const bool leading = current_leader == server_id;
            const bool up_to_date = leading
                    ? state.leader_info && state.leader_info->term == current_term
                    : !state.leader_info;
            if (up_to_date) {
                // Every pass which changed leader_info ends here before the fiber sleeps,
                // so the begin_mutate() waiters always see the latest value.
                state.leader_info_cond.broadcast();
                // We intentionally pass nullptr here. If the tablet is leaving this node,
                // the Raft server will be aborted and the loop will break.
                // The same will happen when the node is shutting down.
                // There's no reason to abort this operation in any other case.
                //
                // wait_for_state_change() reports only the changes made after it is called.
                // Nothing yields between the check above and this call, so no change can
                // slip in between.
                co_await state.server->wait_for_state_change(nullptr);
                continue;
            }

            if (!leading) {
                logger.debug("leader_info_updater({}, group_id={}): this replica {} is no longer a leader, current leader {}",
                    table, gid, server_id, current_leader);
                state.leader_info = std::nullopt;
                continue;
            }

            // Reached once per led term. The leader of a child of a resize has to stay on the node
            // which leads its parent, so we never withdraw the child's priority members.
            if (!_resize_tracker.get_parent_group(gid)) {
                maybe_reset_priority_members(state, gid);
            }
            logger.debug("leader_info_updater({}, group_id={}): current term {}, running read_barrier()",
                table, gid,
                current_term);
            // We intentionally pass nullptr here. If the tablet is leaving this node,
            // the Raft server will be aborted and the loop will break.
            // The same will happen when the node is shutting down.
            // There's no reason to abort this operation in any other case.
            co_await state.server->read_barrier(nullptr);

            if (!state.has_tablet) {
                // This shard no longer hosts the group, e.g. it is the parent of a finalized
                // resize, and update() has scheduled its deletion. The table may hold no data of
                // the group any more. leader_info stays from an older term, if any, so
                // begin_mutate() hands out no timestamps for this one.
                logger.debug("leader_info_updater({}, group_id={}): this shard no longer hosts the group, stopping",
                        table, gid);
                co_return;
            }
            if (!state.storage) {
                // The group is being torn down: its server is aborted.
                state.leader_info = std::nullopt;
                state.leader_info_cond.broadcast();
                co_return;
            }
            // By the group id and not by a tablet id: the group may be a child of a resize, or
            // have lived through one, and the table knows where the data of each group is.
            //
            // The table has the data of a group which this shard hosts: at every stage of a
            // tablet transition, a replica for which hosts_raft_group() holds has the storage of
            // the tablet (locator::get_tablet_storage_state()), and update() and the tables
            // switch to a new tablet map in one step (storage_service::commit_token_metadata_change()).
            // Nothing suspends between the check above and the call.
            const auto last_timestamp = schema->table().get_max_timestamp_for_tablet(gid);
            const auto truncated_at = state.storage->last_truncate().truncated_at;
            // A seal writes nothing to the table, so its timestamp is seeded from the row.
            const auto newest_seal = seal_boundaries_for(gid).transform([] (const auto& b) { return b.newest; }).value_or(api::min_timestamp);
            // The leadership may have changed during the barrier. The next pass re-checks
            // it without yielding, so a stale value is never handed out.
            state.leader_info = leader_info {
                .term = current_term,
                .last_timestamp = std::max({last_timestamp, truncated_at, newest_seal})
            };
            logger.debug("leader_info_updater({}, group_id={}): read_barrier() completed, "
                "new leader term {}, last_timestamp {}",
                table, gid,
                state.leader_info->term,
                state.leader_info->last_timestamp);
        }
    } catch (const raft::request_aborted&) {
        // thrown from read_barrier() and wait_for_state_change when the tablet leaves this shard
        logger.debug("leader_info_updater({}, group_id={}): got raft::request_aborted {}",
            table, gid, std::current_exception());
    } catch (const raft::stopped_error&) {
        // thrown from read_barrier() and wait_for_state_change when the tablet leaves this shard
        logger.debug("leader_info_updater({}, group_id={}): got raft::stopped_error {}",
            table, gid, std::current_exception());
    } catch (const replica::no_such_column_family&) {
        // thrown from find_schema() and schema->table() when the table is dropped
        logger.debug("leader_info_updater({}, group_id={}): got replica::no_such_column_family {}",
            table, gid, std::current_exception());
    } catch (...) {
        on_internal_error(logger, ::format("leader_info_updater({}, group_id={}): unexpected exception: {}",
            table, gid, std::current_exception()));
    }
}

void groups_manager::seal_proposer::start() {
    _fiber = run();
}

future<> groups_manager::seal_proposer::stop() {
    _seal_due.broken();
    co_await std::move(_fiber);
    co_await _gate.close();
}

future<> groups_manager::seal_proposer::run() {
    const auto tick = [] { return injectable_interval("sc_seal_proposer_tick_in_ms", seal_proposer_tick); };
    // Kept across the wake-ups for a due seal, so that they do not put the promotion off.
    lowres_clock::time_point next_promotion = lowres_clock::now() + tick();
    while (true) {
        try {
            co_await _seal_due.wait(next_promotion);
        } catch (const condition_variable_timed_out&) {
        } catch (const broken_condition_variable&) {
            co_return;
        }
        try {
            std::unordered_map<raft::group_id, api::timestamp_type> applied_seals;
            if (lowres_clock::now() >= next_promotion) {
                next_promotion = lowres_clock::now() + tick();
                applied_seals = co_await _gm.min_applied_seals();
            }
            for (auto& [gid, state] : _gm._raft_groups) {
                if (state.leader_info && !state.seal_command_in_flight) {
                    const auto it = applied_seals.find(gid);
                    // In the background, so that a stuck group does not hold the others back.
                    (void)promote_and_seal(gid, state, it != applied_seals.end() ? std::optional(it->second) : std::nullopt);
                }
            }
        } catch (...) {
            if (_gm._as.abort_requested()) {
                co_return;
            }
            logger.warn("seal_proposer: a round failed: {}", std::current_exception());
        }
    }
}

future<> groups_manager::seal_proposer::promote_and_seal(raft::group_id gid, raft_group_state& state,
        std::optional<api::timestamp_type> applied_seal) {
    const auto holder = _gate.hold();
    // Keeps `state` alive.
    const auto srv = try_acquire_server(state);
    if (!srv) {
        co_return;
    }
    state.seal_command_in_flight = true;
    const auto clear = defer([&state] () noexcept { state.seal_command_in_flight = false; });
    if (applied_seal) {
        co_await maybe_promote(gid, state, *applied_seal);
    }
    co_await maybe_seal(gid, state);
}

future<> groups_manager::seal_proposer::maybe_seal(raft::group_id gid, raft_group_state& state) {
    auto srv = try_acquire_server(state);
    if (!srv || !state.storage) {
        co_return;
    }
    // The parent of a resize hands its writes off to its children once it applies start_resize.
    // A seal appended after that would be stamped above the children's writes, and promoting it
    // would vouch for data its log does not carry. The children's seals cover the parent's
    // unsealed tail once the resize is finalized.
    if (_gm._resize_tracker.is_resizing(gid)) {
        co_return;
    }
    const auto& storage = *state.storage;
    const auto& unsealed = storage.unsealed();
    if (storage.seals().size() >= max_pending_seals || !unsealed.first_applied_at) {
        co_return;
    }
    if (unsealed.bytes < seal_bytes
            && lowres_clock::now() - *unsealed.first_applied_at < injectable_interval("sc_seal_interval_in_ms", seal_interval)) {
        co_return;
    }
    co_await append(*srv, gid, [gid] (api::timestamp_type ts, raft::term_t term) {
        logger.debug("seal_proposer: group {}: adding a seal at {}, term {}", gid, ts, term);
        return raft_command{.change = seal_command{.timestamp = ts}};
    });
}

future<> groups_manager::seal_proposer::append(raft_server& srv, raft::group_id gid,
        noncopyable_function<raft_command(api::timestamp_type, raft::term_t)> make_command) {
    try {
        auto disposition = srv.begin_mutate(_gm._as);
        if (auto* wait_for_leader = std::get_if<raft_server::need_wait_for_leader>(&disposition)) {
            // Not ready to lead yet: the pending seals were counted too early, so do not append.
            co_await std::move(wait_for_leader->future);
        } else if (const auto* ts_with_term = std::get_if<raft_server::timestamp_with_term>(&disposition)) {
            // No suspension between begin_mutate() and add_entry(), see coordinator::mutate().
            raft::command raft_cmd;
            ser::serialize(raft_cmd, make_command(ts_with_term->timestamp, ts_with_term->term));
            co_await srv.server().add_entry(std::move(raft_cmd), raft::wait_type::applied, &_gm._as);
        }
    } catch (...) {
        logger.debug("seal_proposer: group {}: the command was not applied: {:t}", gid, std::current_exception());
    }
}

future<> groups_manager::seal_proposer::maybe_promote(raft::group_id gid, raft_group_state& state, api::timestamp_type applied_seal) {
    auto srv = try_acquire_server(state);
    if (!srv || !state.storage) {
        co_return;
    }
    const auto& seals = state.storage->seals();
    const auto seal = std::ranges::find_if(seals | std::views::reverse, [&] (const raft_seal& s) { return s.ts <= applied_seal; });
    if (seal == seals.rend()) {
        co_return;
    }
    co_await append(*srv, gid, [gid, idx = seal->idx] (api::timestamp_type, raft::term_t term) {
        logger.debug("seal_proposer: group {}: promoting the seal at {}, term {}", gid, idx, term);
        return raft_command{.change = promote_command{.seal_idx = idx}};
    });
}

// The raft group configuration implied by a tablet's replica set and the stage its
// migration is in; see "Strongly-consistent tablets" in docs/dev/topology-over-raft.md.
//
// A replica leaves the group in two changes: it is demoted to a non-voter first, and
// removed by a later stage, once no request can still be inside its raft server with
// a view that lets it serve. The pending replica joins as a non-voter and is promoted
// once it has caught up.
raft::config_member_set expected_raft_config(
        const locator::tablet_info& tinfo,
        const locator::tablet_transition_info* trinfo) {
    // The non-voter is inserted after the voters, so that an intra-node migration, where
    // the leaving and the pending replica share a host, doesn't demote that host.
    const auto config = [] (const locator::tablet_replica_set& voters,
            const std::optional<locator::tablet_replica>& non_voter = std::nullopt) {
        raft::config_member_set members;
        members.reserve(voters.size() + 1);
        for (const auto& r : voters) {
            members.emplace(raft::server_address{to_server_id(r.host), {}}, raft::is_voter::yes);
        }
        if (non_voter) {
            members.emplace(raft::server_address{to_server_id(non_voter->host), {}}, raft::is_voter::no);
        }
        return members;
    };

    if (!trinfo) {
        return config(tinfo.replicas);
    }

    switch (trinfo->stage) {
        case tablet_transition_stage::start_migration:
        case tablet_transition_stage::sc_remove_pending:
        case tablet_transition_stage::cleanup_target:
        case tablet_transition_stage::revert_migration:
            return config(tinfo.replicas);

        case tablet_transition_stage::sc_add_nonvoter:
        case tablet_transition_stage::sc_snapshot_transfer:
        case tablet_transition_stage::sc_rollback:
            return config(tinfo.replicas, trinfo->pending_replica);

        case tablet_transition_stage::sc_become_voter:
            return config(trinfo->next, get_leaving_replica(tinfo, *trinfo));

        case tablet_transition_stage::use_new:
        case tablet_transition_stage::cleanup:
        case tablet_transition_stage::end_migration:
            return config(trinfo->next);

        case tablet_transition_stage::write_both_read_old_fallback_cleanup:
        case tablet_transition_stage::rebuild_repair:
        case tablet_transition_stage::repair:
        case tablet_transition_stage::end_repair:
        case tablet_transition_stage::restore:
        case tablet_transition_stage::restore_repair:
            break;
    }
    on_internal_error(logger, format("expected_raft_config: unexpected transition stage {} of a strongly "
            "consistent tablet", trinfo->stage));
}

// Should this node host a raft server for the tablet's group at the tablet's current
// migration stage?
//
// A replica hosts the group while it is a member of any configuration the group may
// have while a view of the stage is live. The pending replica also hosts from
// start_migration on, so that it can be added.
//
// Hosting ends only with the publish of a stage: raft never tells a removed server
// about its removal, and after a restart hosting is derived from the stage again. The
// stage that ends it is published after two things: a drain of every request that
// could still be inside the replica's server with a view that lets it serve, and the
// sync that removed the replica from the configuration. For the leaving replica that
// is cleanup, after use_new drained and removed it. For the pending one it is
// cleanup_target, after sc_remove_pending did. So no request holds the server when it
// is torn down, and the leader never replicates into a server that is gone.
bool hosts_raft_group(const locator::tablet_info& tinfo,
        const locator::tablet_transition_info* trinfo,
        const locator::tablet_replica& replica) {
    if (!trinfo) {
        return locator::contains(tinfo.replicas, replica);
    }

    const auto is_pending = trinfo->pending_replica == replica;

    switch (trinfo->stage) {
        case tablet_transition_stage::start_migration:
        case tablet_transition_stage::sc_add_nonvoter:
        case tablet_transition_stage::sc_snapshot_transfer:
        case tablet_transition_stage::sc_become_voter:
        case tablet_transition_stage::use_new:
        case tablet_transition_stage::sc_rollback:
        case tablet_transition_stage::sc_remove_pending:
            return locator::contains(tinfo.replicas, replica) || is_pending;

        case tablet_transition_stage::cleanup:
        case tablet_transition_stage::end_migration:
            return locator::contains(trinfo->next, replica);

        case tablet_transition_stage::cleanup_target:
        case tablet_transition_stage::revert_migration:
            return locator::contains(tinfo.replicas, replica);

        case tablet_transition_stage::write_both_read_old_fallback_cleanup:
        case tablet_transition_stage::rebuild_repair:
        case tablet_transition_stage::repair:
        case tablet_transition_stage::end_repair:
        case tablet_transition_stage::restore:
        case tablet_transition_stage::restore_repair:
            return locator::contains(tinfo.replicas, replica);
    }
    on_internal_error(logger, format("hosts_raft_group: unknown tablet transition stage {}",
            static_cast<int>(trinfo->stage)));
}

// What modify_config() has to be given to turn `current` into `expected`. A member whose
// voting status differs is added again, with the expected status.
struct config_delta {
    std::vector<raft::config_member> to_add;
    std::vector<raft::server_id> to_del;
};

static config_delta diff_config(const raft::config_member_set& expected, const raft::config_member_set& current) {
    config_delta delta;
    for (const auto& member : expected) {
        const auto it = current.find(member.addr.id);
        if (it == current.end() || it->can_vote != member.can_vote) {
            delta.to_add.push_back(member);
        }
    }
    for (const auto& member : current) {
        if (!expected.contains(member.addr.id)) {
            delta.to_del.push_back(member.addr.id);
        }
    }
    return delta;
}

future<> groups_manager::handle_migration_rpc(const char* verb, rpc::opt_time_point timeout, raft::server_id dst_id,
        global_tablet_id tablet, raft::group_id group_id, unsigned shard, service::session_id session,
        sstring stage_name, migration_rpc_method method) {
    if (_raft_gr.get_my_raft_id() != dst_id) {
        throw raft_destination_id_not_correct{_raft_gr.get_my_raft_id(), dst_id};
    }
    // The coordinator owns the budget for one attempt.
    if (!timeout) {
        on_internal_error(logger, format("{}({}-{}): no timeout", verb, tablet, group_id));
    }
    if (shard >= this_smp_shard_count()) {
        throw std::runtime_error(format("{}({}-{}): shard {} out of range", verb, tablet, group_id, shard));
    }
    const auto deadline = *timeout;
    const auto stage = locator::tablet_transition_stage_from_string(stage_name);
    logger.debug("Received {} for tablet {}, group id {}, at stage {} in session {}, target shard {}.", verb, tablet, group_id, stage, session, shard);

    // This node may not have applied the stage the RPC was sent for yet: a strongly
    // consistent migration runs no barrier at some of its stages. Catching up keeps the
    // target shard from refusing an RPC that is current.
    co_await _mm.get_group0_barrier().trigger(_as);

    // The explicit object parameter copies the captures into the coroutine frame.
    co_await container().invoke_on(shard, [verb, tablet, group_id, session, stage, deadline, method]
            (this auto, groups_manager& gm) -> future<> {
        locator::tablet_metadata_guard guard(gm._db.find_column_family(tablet.table), tablet);

        // An RPC that arrives late was sent for an earlier stage, or for an earlier
        // migration of the tablet, which the session identifies: a strongly consistent
        // migration keeps one session from the stage after start_migration to its end.
        // Acting on the stage found here instead could run a sync's change before that
        // stage's barrier drained the requests the change puts at risk, or reach for a
        // raft server this replica no longer hosts.
        {
            const auto& tmap = guard.get_tablet_map();
            const auto* trinfo = tmap.get_tablet_transition_info(tablet.tablet);
            if (!trinfo || trinfo->session_id != session || trinfo->stage != stage) {
                const auto msg = fmt::format("{}({}-{}): sent for stage {} in session {}, but the tablet is {}",
                        verb, tablet, group_id, stage, session,
                        trinfo ? fmt::format("at stage {} in session {}", trinfo->stage, trinfo->session_id)
                               : std::string("not in transition"));
                logger.debug("{}", msg);
                throw std::runtime_error(msg);
            }

            const auto this_replica = locator::tablet_replica {
                .host = guard.get_token_metadata()->get_my_id(),
                .shard = this_shard_id()
            };
            if (!hosts_raft_group(tmap.get_tablet_info(tablet.tablet), trinfo, this_replica)) {
                // The coordinator sends these RPCs only to replicas that host the group at
                // the stage.
                on_internal_error(logger, format("{}({}-{}): replica {} doesn't host the group at stage {}",
                        verb, tablet, group_id, this_replica, trinfo->stage));
            }
        }

        // Ends the call at the coordinator's deadline, when the tablet's stage moves on,
        // or when the manager stops, whichever comes first. The raft calls of `method`
        // are aborted by it too.
        abort_on_expiry aoe(deadline);
        auto sub = utils::chain_abort_source(aoe.abort_source(), guard.get_abort_source());
        auto stop_sub = utils::chain_abort_source(aoe.abort_source(), gm._as);
        const auto server = co_await gm.acquire_server(tablet.table, group_id, aoe.abort_source());

        // Supersedes the migration RPC still running on the group, if any, before `method`
        // first reads the group's state. A sync that is superseded proposes nothing more,
        // so a later sync doesn't need a barrier to fence an earlier one; see sc_rollback
        // in the topology coordinator.
        auto& state = server._state;
        if (state.migration_rpc_as) {
            state.migration_rpc_as->request_abort();
        }
        const auto rpc_as = make_lw_shared<abort_source>();
        state.migration_rpc_as = rpc_as;
        auto rpc_sub = utils::chain_abort_source(aoe.abort_source(), *rpc_as);
        // Runs while `server` still holds the group's gate, so `state` is alive.
        const auto uninstall = defer([&state, rpc_as] () noexcept {
            if (state.migration_rpc_as == rpc_as) {
                state.migration_rpc_as = nullptr;
            }
        });

        co_await (gm.*method)(tablet, group_id, server, guard, aoe.abort_source());
        logger.debug("Completed {} for tablet {}, group id {}, at stage {}.", verb, tablet, group_id, stage);
    });
}

future<> groups_manager::sync_raft_group_config(global_tablet_id tablet, raft::group_id gid, const raft_server& server,
        locator::tablet_metadata_guard& guard, abort_source& as) {
    // Taken from the guard's tablet map, which a later suspension may replace. Right for
    // the whole call: a transition's replica sets don't change, and a change of stage
    // aborts the call.
    const auto expected_config = std::invoke([&] {
        const auto& tmap = guard.get_tablet_map();
        return expected_raft_config(tmap.get_tablet_info(tablet.tablet), tmap.get_tablet_transition_info(tablet.tablet));
    });

    auto retry = exponential_backoff_retry(10ms, 1s);
    while (true) {
        const auto config = server.server().get_configuration();
        auto [to_add, to_del] = diff_config(expected_config, config.current);
        // In a joint configuration the delta against C_new is already empty, but the
        // change hasn't finished yet.
        if (to_add.empty() && to_del.empty() && !config.is_joint()) {
            logger.debug("The raft configuration of tablet {}, group id {}, converged to {}.", tablet, gid, config.current);
            break;
        }

        // Checked right before a change is proposed, with no suspension in between, as
        // modify_config() appends its entry before it first suspends. Once the stage has
        // moved on on this host, or a newer migration RPC superseded this one, this call
        // proposes nothing more; a change it proposed before that is already in the log,
        // where the newer call sees it.
        if (as.abort_requested()) {
            const auto msg = fmt::format("sync_raft_group_config({}-{}): raft configuration didn't converge before "
                    "the deadline, the stage moved on, or a newer call superseded this one: missing to_add={}, "
                    "to_del={}, current config: {}",
                    tablet, gid, to_add, to_del, config);
            logger.debug("{}", msg);
            throw std::runtime_error(msg);
        }

        // Only the errors below have known causes that resolve on their own, so only
        // they are retried here. Anything else goes to the coordinator.
        try {
            if (server.server().is_leader()) {
                // A joint configuration has to resolve before another change is proposed.
                if (!config.is_joint()) {
                    if (utils::get_local_injector().enter("sc_config_sync_fail")) {
                        throw std::runtime_error("sc_config_sync_fail injection");
                    }
                    logger.debug("Proposing a raft configuration change for tablet {}, group id {}: adding {}, removing {}.", tablet, gid, to_add, to_del);
                    co_await server.server().modify_config(std::move(to_add), std::move(to_del), &as);
                    continue;
                }
            }
            // A follower waits for the leader's change to reach it, and checks again after
            // the backoff below. A configuration takes effect once its entry is appended,
            // so a read barrier isn't needed, and it would also wait for the state machine
            // to apply the log, however far behind that is.
        } catch (const raft::not_a_leader& e) {
            // The leadership moved while the change was in flight.
            logger.debug("sync_raft_group_config({}-{}): {:t}, retrying", tablet, gid, e);
        } catch (const raft::commit_status_unknown& e) {
            // The leadership moved, and the change may or may not have landed; the next
            // pass sees which.
            logger.debug("sync_raft_group_config({}-{}): {:t}, retrying", tablet, gid, e);
        } catch (const raft::conf_change_in_progress& e) {
            // Another change is still in flight on this server: a duplicate of this sync,
            // or an earlier change whose final entry isn't committed yet.
            logger.debug("sync_raft_group_config({}-{}): {:t}, retrying", tablet, gid, e);
        } catch (const raft::request_aborted&) {
            // The deadline passed or the stage moved on; the next pass reports it.
        }

        try {
            co_await retry.retry(as);
        } catch (...) {
            // Aborted; reported on the next pass.
        }
    }

    const auto is_expected_voter = [&expected_config] (raft::server_id id) {
        const auto it = expected_config.find(id);
        return it != expected_config.end() && it->can_vote == raft::is_voter::yes;
    };
    if (is_expected_voter(_raft_gr.get_my_raft_id())) {
        // After a demotion - of the leaving replica at sc_become_voter, of the pending
        // one at sc_rollback - this replica may still name the demoted leader. Waiting
        // for a voter here, before the coordinator publishes the next stage, keeps the
        // requests of that stage from finding a named leader outside their serving set.
        // Only the expected voters serve at the next stage, so only they wait.
        //
        // One wait is not enough: raft hands leadership over only to a voter that holds
        // the whole log, so until one does, the demoted leader keeps leading, and each of
        // its messages - same term - makes this replica name it again. Every pass ends on
        // a leader's message, and the loop ends once a voter wins an election: its higher
        // term makes this replica reject the demoted leader's messages.
        for (auto leader = server.server().current_leader(); !leader || !is_expected_voter(leader);
                leader = server.server().current_leader()) {
            logger.debug("sync_raft_group_config({}-{}): named leader {} is not a voter of {}, waiting",
                    tablet, gid, leader, expected_config);
            co_await server.server().wait_for_leader(&as, bool(leader));
        }
    }

    // Test-only: hold the migration at this stage once this replica has converged.
    co_await utils::get_local_injector().inject("sc_pause_after_config_sync", utils::wait_for_message(5min));
}

future<snapshot_state> groups_manager::stream_group_snapshot(snapshot_request req) {
    const auto it = _raft_groups.find(req.group_id);
    auto srv = it != _raft_groups.end() ? try_acquire_server(it->second) : std::nullopt;
    if (!srv) {
        co_await coroutine::return_exception(std::runtime_error(fmt::format(
                "group {}: can't serve the snapshot at {}, the group's server is not running on this shard", req.group_id, req.idx)));
    }
    auto& group = it->second;
    if (const auto applied = srv->server().get_status().applied_idx; applied < req.idx) {
        co_await coroutine::return_exception(std::runtime_error(fmt::format(
                "group {}: can't serve the snapshot at {}, applied only up to {}", req.group_id, req.idx, applied)));
    }

    const auto schema = _db.find_column_family(group.tablet.table).schema();
    streaming::stream_files_request files;
    files.ops_id = req.ops_id;
    files.keyspace_name = schema->ks_name();
    files.table_name = schema->cf_name();
    files.table = group.tablet.table;
    // No range: it could be another tablet's by the time the sstables are taken. The tablet
    // is found by the group id then.
    files.targets = {streaming::node_and_shard{req.target_host, req.target_shard}};
    files.topo_guard = service::null_topology_guard;
    files.reason = streaming::stream_reason::snapshot_transfer;

    std::optional<snapshot_state> state;
    co_await streaming::tablet_stream_files_handler(_db, _ms, std::move(files),
            [&] (replica::table& t) -> future<utils::chunked_vector<sstables::sstable_files_snapshot>> {
        auto sstables = co_await t.take_storage_snapshot(req.group_id, [&] {
            // The teardown clears it once the server is aborted.
            if (!group.storage) {
                throw std::runtime_error(fmt::format("group {}: stopped while serving the snapshot at {}", req.group_id, req.idx));
            }
            // FIXME: serve a tablet which is resized. Its sstables hold the writes of its children
            // too, and the replica which installs them would lose what its own children applied.
            if (_resize_tracker.is_resizing(req.group_id)) {
                throw std::runtime_error(fmt::format("group {}: can't serve the snapshot at {}, the tablet is resized", req.group_id, req.idx));
            }
            const auto& storage = *group.storage;
            state = snapshot_state{.truncate = storage.last_truncate(), .seals = storage.seals(), .promoted_seal = storage.promoted_seal(),
                    .schema_version = t.schema()->version()};
        });
        // The snapshot has to reach:
        //  - the truncate: the replica applies the log again from the snapshot's index, and
        //    the truncate with it, which would drop the data it has just received.
        //  - the promoted seal: the replica applies the log again from the snapshot's index. A
        //    write below the seal and its tombstone may be purged here already. Applied again
        //    there, the tombstone could be purged before the write is flushed.
        const auto truncate_index = state->truncate.truncate_index;
        const auto promoted_idx = state->promoted_seal ? state->promoted_seal->idx : raft::index_t(0);
        if (truncate_index > req.idx || promoted_idx > req.idx) {
            // So ask raft for a newer snapshot, for the retry.
            // Not waited for: the request fails either way. The handle moved into the continuation
            // keeps the group's server from being destroyed until the snapshot is done.
            auto& server = srv->server();
            (void)server.trigger_snapshot(&_as).then_wrapped([gid = req.group_id, srv = std::move(*srv)] (future<bool> f) {
                if (f.failed()) {
                    auto ex = f.get_exception();
                    // The group or the node is stopping.
                    const auto stopping = try_catch<raft::request_aborted>(ex) || try_catch<raft::stopped_error>(ex);
                    logger.log(stopping ? log_level::debug : log_level::warn,
                            "group {}: failed to take a newer snapshot: {}", gid, ex);
                } else if (!f.get()) {
                    logger.debug("group {}: no newer snapshot taken, nothing applied since the last one", gid);
                }
            });
            co_await coroutine::return_exception(std::runtime_error(truncate_index > req.idx
                    ? fmt::format("group {}: can't serve the snapshot at {}, below the truncate at {}", req.group_id, req.idx, truncate_index)
                    : fmt::format("group {}: can't serve the snapshot at {}, below the promoted seal at {}", req.group_id, req.idx, promoted_idx)));
        }
        // The group's teardown waits for the handle. The stream needs it no more: the files
        // are kept by the snapshot.
        srv.reset();
        // A replica which has applied the log up to the promoted seal and the last truncate
        // has all the data below the seal. It gets only the sstables above it.
        if (const auto& promoted = state->promoted_seal;
                promoted && req.applied_idx >= promoted->idx && req.applied_idx >= state->truncate.truncate_index) {
            const auto below = std::ranges::remove_if(sstables, [&] (const auto& s) {
                return s.sst->get_stats_metadata().max_timestamp < promoted->ts;
            });
            sstables.erase(below.begin(), below.end());
            state->optimized = true;
        }
        logger.info("group {}: serving the snapshot at {} to {} with {} sstables{}", req.group_id, req.idx, req.target_host, sstables.size(),
                state->optimized ? fmt::format(", those above the promoted seal at {}", state->promoted_seal->idx) : "");
        co_return sstables;
    });
    co_return std::move(*state);
}

future<> groups_manager::wait_for_snapshot_transfer(global_tablet_id tablet, raft::group_id gid, const raft_server& server,
        locator::tablet_metadata_guard& guard, abort_source& as) {
    co_await utils::get_local_injector().inject("sc_wait_for_snapshot_transfer", utils::wait_for_message(20min));
    co_await server.server().read_barrier(&as);
}

const groups_manager::raft_group_state& groups_manager::update_raft_group(global_tablet_id tablet, raft::group_id id,
        std::vector<raft::server_id> priority_members, const token_metadata_ptr& tm, lw_shared_ptr<replica::table> table) {
    auto& state = _raft_groups[id];
    state.has_tablet = true;
    state.tablet = tablet;
    // A server which is not started yet gets the priority members on its start.
    set_priority_members(state, id, std::move(priority_members));
    if (state.gate && !state.gate->is_closed()) {
        return state;
    }

    auto& metrics = get_table_metrics(*table->schema());
    logger.info("update(): starting raft server for tablet {}, group id {}", tablet, id);
    state.gate = make_lw_shared<gate>();
    // Still linked if the previous start hasn't finished yet.
    if (!state.is_linked()) {
        _starting_groups.push_back(state);
    }
    register_seal_boundaries_provider(_db.find_column_family(tablet.table));

    // The log commitlog replay recovered for the group, if this is its first start since then.
    recovered_raft_log recovered;
    if (auto node = _recovered_logs.extract(id)) {
        recovered = std::move(node.mapped());
    }
    chain_control_op(state, id, [this, &state, tablet, id, tm, g = state.gate,
            m = metrics.weak_from_this(), server_stats = metrics.server_stats(),
            rpc_stats = metrics.rpc_stats(), apply_stats = metrics.apply_stats(), table = std::move(table),
            recovered = std::move(recovered)] () mutable -> future<> {
        std::tie(state.server, state.storage) = co_await start_raft_group(tablet, id, std::move(tm),
                std::move(server_stats), std::move(rpc_stats), std::move(apply_stats),
                state.effective_priority_members(), std::move(table), std::move(recovered));
        state.metrics = std::move(m);
        if (state.metrics) {
            state.metrics->add_server(*state.server);
        }
        state.leader_info_updater = leader_info_updater(state, tablet.table, id);
        co_await wait_for_first_leader(tablet, id, state, *g);

        // If a restart is already queued behind us, the group isn't started yet; that
        // start will unlink the state.
        if (state.gate.get() == g.get()) {
            _starting_groups.erase(_starting_groups.iterator_to(state));
        }
        logger.info("update(): raft server for tablet {} and group id {} is started", tablet, id);
    });
    return state;
}

future<> groups_manager::wait_for_first_leader(global_tablet_id tablet, raft::group_id id, raft_group_state& state,
        gate& g) {
    // Up to a minute, and not beyond a deletion queued for this incarnation: `g` is its
    // gate, while state.gate may already be a later incarnation's open gate. The server
    // can't be destroyed meanwhile: a deletion runs only after the start that calls this.
    abort_on_expiry aoe(lowres_clock::now() + std::chrono::seconds(60));
    const auto stop_sub = utils::chain_abort_source(aoe.abort_source(), _as);
    while (auto holder = g.try_hold()) {
        auto srv = raft_server(state, std::move(*holder));
        auto res = srv.begin_mutate(aoe.abort_source());
        auto* w = get_if<raft_server::need_wait_for_leader>(&res);
        if (!w) {
            co_return;
        }
        logger.debug("The raft group of tablet {}, group id {}, waits for its first leader: {}.", tablet, id,
                srv.server().current_leader() ? "its leader state isn't ready yet" : "no leader is known");
        auto f = co_await coroutine::as_future(std::move(w->future));
        if (f.failed()) {
            auto ex = f.get_exception();
            if (_as.abort_requested()) {
                logger.debug("update(): stopped waiting for leader for tablet {}, group id {}, the manager is stopping",
                        tablet, id);
            } else {
                const auto conf = srv.server().get_configuration();
                logger.warn("update(): waiting for leader timed out for tablet {}, group id {}: {}, this replica is {} of "
                        "the group's configuration {}", tablet, id, ex,
                        conf.contains(srv.server().id()) ? "a member" : "not a member", conf);
            }
            co_return;
        }
    }
}

void groups_manager::update(token_metadata_ptr new_tm) {
    if (!_features.strongly_consistent_tables) {
        return;
    }
    // Before the checks below: once the manager is stopping, update() no longer follows the tablet
    // map while the tables still do. A group marked as hosted by an older map would then look for
    // its data in a table which may have regrouped it.
    for (auto& [id, state]: _raft_groups) {
        state.has_tablet = false;
    }
    if (_as.abort_requested()) {
        logger.debug("update(): ignoring token metadata version {}, the manager is stopping", new_tm->get_version());
        return;
    }

    if (!_started) {
        _pending_tm = new_tm;
        return;
    }

    drop_dropped_tables_metrics();

    const auto this_replica = locator::tablet_replica {
        .host = new_tm->get_my_id(),
        .shard = this_shard_id()
    };

    const auto& tablets = new_tm->tablets();

    _leader_cache.begin_sweep();
    for (const auto& [table_id, _]: tablets.all_table_groups()) {
        const auto& tablet_map = tablets.get_tablet_map(table_id);
        if (!tablet_map.has_raft_info()) {
            continue;
        }
        const auto table = _db.get_tables_metadata().get_table_if_exists(table_id);
        if (!table) {
            // The groups of a table the database does not have keep has_tablet false, which
            // schedules the deletion of their raft servers below.
            continue;
        }
        // The database has the table, hence its keyspace too: a keyspace is dropped only
        // after all its tables.
        const auto ks_metadata = _db.find_keyspace(table->schema()->ks_name()).metadata();
        for (const auto& tid: tablet_map.tablet_ids()) {
            const auto id = tablet_map.get_tablet_raft_info(tid).group_id;
            _leader_cache.mark_seen(id);

            const auto& tinfo = tablet_map.get_tablet_info(tid);
            const auto* trinfo = tablet_map.get_tablet_transition_info(tid);
            if (!hosts_raft_group(tinfo, trinfo, this_replica)) {
                // Either the tablet has no replica on this node, or a migration has
                // ended this node's membership in the group. Leaving has_tablet false
                // schedules the deletion of the raft server below.
                continue;
            }
            const auto tablet = global_tablet_id{table_id, tid};

            // The group serves a tablet of its own, so if a resize created it, that resize was
            // finalized. We check this on its own rather than with the case below, because a single
            // token metadata change can carry both the finalization of one resize and the start of
            // another in which this group is the parent. It goes before the group gets its own
            // priority members below: from then on, the parent's leader_info_updater() finds no
            // children to give its leader to.
            _resize_tracker.finalize_resize(id);

            // A resize this replica has observed only ever ends by the tablet map being replaced,
            // which takes the parent's tablet away and has its teardown drop the state.
            const auto* resize_info = tablet_map.has_raft_resize_info(tid) ? &tablet_map.get_raft_resize_info(tid) : nullptr;
            if (resize_info) {
                _resize_tracker.set_children(id, resize_info->new_gids);
            }

            // During a migration within the rack, both the leaving and the pending replica may
            // be listed; Raft takes whichever is a voter.
            auto priority_members = preferred_leaders(ks_metadata->preferred_rack(),
                    serving_replicas(tinfo, trinfo),
                    new_tm->get_topology());
            if (const auto host = utils::get_local_injector().inject_parameter<std::string_view>("sc_preferred_leader_override")) {
                priority_members = {raft::server_id(utils::UUID(*host))};
            }
            const auto& state = update_raft_group(tablet, id, std::move(priority_members), new_tm, table);

            if (resize_info) {
                // A new child elects its first leader on its priority member, so we give it the
                // leader of its parent before it starts. A parent without a server yet sets it
                // from its leader_info_updater() once it starts.
                const auto parent_leader = state.server ? state.server->current_leader() : raft::server_id{};
                for (const auto new_gid : resize_info->new_gids) {
                    update_raft_group(tablet, new_gid,
                            parent_leader ? std::vector{parent_leader} : std::vector<raft::server_id>{},
                            new_tm, table);
                }
            }
        }
    }
    _leader_cache.end_sweep();

    // A group whose tablet left this shard is never replayed, so release its segments.
    schedule_raft_groups_deletion(group_deletion_reason::tablet_left);
}

future<raft_server> groups_manager::acquire_server(table_id table_id, raft::group_id group_id, abort_source& as) {
    if (!_features.strongly_consistent_tables) {
        on_internal_error(logger, "strongly consistent tables are not enabled on this shard");
    }

    // A concurrent DROP TABLE may have already removed the table from database
    // registries and erased the raft group from _raft_groups via
    // schedule_raft_group_deletion.  The schema.table() in select_replicas()
    // might not fail though in this case because someone might be holding
    // lw_shared_ptr<table>, so that the table is dropped but the table object
    // is still alive.
    //
    // Check that the table still exists. The table is removed from the
    // database (via schema_applier::commit_tables_and_views) BEFORE
    // groups_manager::update() is called (which triggers gate closure via
    // schedule_raft_group_deletion). Since there's no scheduling point
    // between the column_family_exists check and try_hold below, the gate
    // cannot be closed if the table exists.
    //
    // Node shutdown also closes gates (groups_manager::stop_all_shards() closes every gate
    // regardless of table existence), but it requests _as on every shard before it closes
    // any gate. A request that comes after that, for example through the maintenance
    // socket, is refused here. There is no scheduling point from here to try_hold() either.
    if (_as.abort_requested()) {
        return make_exception_future<raft_server>(_as.abort_requested_exception_ptr());
    }
    if (!_db.column_family_exists(table_id)) {
        return make_exception_future<raft_server>(
            replica::no_such_column_family(table_id));
    }

    const auto it = _raft_groups.find(group_id);
    if (it == _raft_groups.end()) {
        on_internal_error(logger, format("raft group {} of table {} not found", group_id, table_id));
    }
    auto& state = it->second;
    auto h = state.gate->try_hold();
    if (!h) {
        on_internal_error(logger, format("acquire_server: gate closed for group {} while table {} exists", group_id, table_id));
    }
    if (!state.server_control_op.available()) {
        logger.trace("Waiting for the raft server of group id {} to start.", group_id);
    }
    // Holder and future are taken atomically, so the future completes with the
    // start that created this gate, whose server the holder protects.
    return state.server_control_op.get_future(as).then([&state, h = std::move(*h)] mutable {
        return raft_server(state, std::move(h));
    });
}

void groups_manager::set_priority_members(raft_group_state& state, raft::group_id gid, std::vector<raft::server_id> members) {
    if (members == state.priority_members) {
        return;
    }
    state.priority_members = std::move(members);
    if (state.gate && !state.gate->is_closed()) {
        chain_control_op(state, gid, [&state] {
            state.server->set_priority_members(state.effective_priority_members());
            return make_ready_future<>();
        });
    }
}

future<> groups_manager::start(recovered_raft_logs recovered_logs) {
    _recovered_logs = std::move(recovered_logs);

    // Register the commitlog's flush handler, which tells every group how far the
    // commitlog has closed segments. Gated on the configuration flag: the cluster
    // feature can enable while the node runs, and update() then starts groups
    // without start() running again, so a handler registered behind the feature
    // could be missing. The flag also decides whether system.raft_groups has a
    // schema at all: asking for its id without the flag aborts.
    if (_db.get_config().check_experimental(
                db::experimental_features_t::feature::STRONGLY_CONSISTENT_TABLES)) {
        // The database always has a commitlog. The enable_commitlog and
        // enable_in_memory_data_store options only keep the tables of eventually
        // consistent keyspaces from writing to it.
        auto* commitlog = _db.commitlog();
        SCYLLA_ASSERT(commitlog);

        // Tests may shrink the in-memory raft log, so that a follower with a stalled
        // state machine reaches its bound after a few thousand small writes instead of
        // ~21MB of them, or so that a small commitlog can hold a follower's whole log.
        // The trailing part is half of the log: a follower which stopped taking
        // entries stays reachable until its leader writes that much more, and gets a
        // snapshot after that. A snapshot keeps at most
        // snapshot_trailing entries as well, 200 by default, which small writes reach
        // long before the byte limit, so that one is lifted. The value has to be at
        // least twice max_command_size, or raft::server refuses the configuration.
        //
        // The threshold and the trailing part can be set on their own, e.g. for a
        // follower whose log fills up below the threshold. A leader admits a command
        // only once it fits into max_log_size, and frees room only by a snapshot at the
        // threshold, so a node which may be a leader needs max_log_size -
        // snapshot_threshold_log_size of at least max_command_size, or it can stop
        // admitting commands for good.
        auto& injector = utils::get_local_injector();
        if (const auto size = injector.inject_parameter<size_t>("sc_raft_max_log_size")) {
            _raft_max_log_size = *size;
            _raft_snapshot_threshold_log_size = injector.inject_parameter<size_t>(
                    "sc_raft_max_log_size", "snapshot_threshold_log_size").value_or(*size / 4 * 3);
            _raft_snapshot_trailing_size = injector.inject_parameter<size_t>(
                    "sc_raft_max_log_size", "snapshot_trailing_size").value_or(*size / 2);
            _raft_snapshot_trailing = std::numeric_limits<size_t>::max();
        }
        // Lets a test write a single entry larger than half a commitlog segment. It
        // must not exceed max_log_size - snapshot_trailing_size, or raft::server
        // refuses the configuration.
        if (const auto size = injector.inject_parameter<size_t>("sc_raft_max_command_size")) {
            _raft_max_command_size = *size;
        }

        {
            // Make sure the commitlog can accept the largest batch a group may write.
            //
            // The worst case is a follower writing its whole log as one batch. Raft
            // bounds a follower's log by max_log_size + snapshot_trailing_size. A
            // follower which installed a snapshot from its leader holds no trailing
            // entries, so the whole bound can be entries it has not persisted yet,
            // and its raft io fiber writes every entry appended since its previous
            // batch as one batch. We add 1/8 on top for the bytes raft does not
            // count: batch and entry headers, configuration entries and commitlog
            // checksums.
            //
            // The commitlog rejects any entry larger than its per-shard disk limit
            // minus one segment, and a rejected batch stops the group's raft io fiber,
            // which takes the node down. A limit of 0 (commitlog_total_space_in_mb: 0)
            // means unlimited, so the commitlog accepts an entry of any size.
            //
            // The check covers one batch only. Every group and table of the shard
            // shares the commitlog, which deletes segments oldest first, so a group
            // that cannot commit, e.g. one that lost its majority, keeps the segment
            // of its oldest unreleased batch on disk and every newer segment too. Once
            // they reach the disk limit, every write of the shard waits for a free
            // segment. The group may stay stuck even after its majority returns: its
            // raft io fiber persists a new term or new entries before it applies
            // committed ones. A restart keeps only the entries not yet known to be
            // committed. No bound checked here can rule this out, since the number of
            // groups on a shard changes. SCYLLADB-670 tracks the fix. Until then, a
            // node stuck this way gets going again once commitlog_total_space_in_mb
            // is raised and the node restarted.
            const uint64_t largest_batch = (_raft_max_log_size + _raft_snapshot_trailing_size) * 9 / 8;
            const uint64_t segment_size = std::max<uint64_t>(commitlog->active_config().commitlog_segment_size_in_mb, 1)
                    * 1024 * 1024;
            if (commitlog->disk_limit() != 0 && commitlog->disk_limit() < largest_batch + segment_size) {
                throw std::runtime_error(fmt::format(
                        "the commitlog holds at most {} bytes per shard, and a raft batch of a strongly "
                        "consistent table needs up to {} bytes on top of one {}-byte segment. Raise "
                        "commitlog_total_space_in_mb", commitlog->disk_limit(), largest_batch, segment_size));
            }
        }

        // A round names one table, and only a round naming system.raft_groups says
        // which of a group's segments are closed: a segment holding a live segment
        // record is dirty under system.raft_groups because of the record's own
        // reference (see segment_record::ref). A round naming the tablet's table says
        // nothing, since a segment can hold raft entries the tablet's table has
        // nothing in.
        _flush_handler.emplace(commitlog->add_flush_handler(
                [this, raft_groups = db::system_keyspace::raft_groups()](db::cf_id_type id, db::replay_position pos) {
            if (id != raft_groups->id()) {
                return;
            }

            for (auto& [group_id, state] : _raft_groups) {
                if (state.storage) {
                    state.storage->mark_segment_closed(pos);
                }
            }

            // The releases above move segment references at or below pos into the
            // system.raft_groups memtable. The commitlog calls its flush handlers in
            // no fixed order, so the database's handler may have run first, found
            // nothing at or below pos and skipped the flush, leaving the segments to
            // the next round. This call adds no work otherwise. It returns at once if
            // the memtable holds nothing at or below pos. If the database's handler
            // requested a flush in this round, the call joins it: a round calls the
            // handlers without yielding, and memtable_list::flush() hands every
            // request the same flush until it switches the memtable.
            (void)raft_groups->table().flush_memtables(pos).handle_exception([pos](std::exception_ptr e) {
                logger.error("failed to flush system.raft_groups up to {}: {:t}", pos, e);
            });
        }));
    }

    // Set at boot whenever the feature is on, so on any node with rows in system.raft_groups.
    // Replay recovers a log only for a group with a row.
    if (!_pending_tm) {
        if (!_recovered_logs.empty()) {
            on_internal_error(logger, format("start(): {} recovered raft logs, but no token metadata to start "
                    "their groups with", _recovered_logs.size()));
        }
        _started = true;
        _seal_proposer.start();
        co_return;
    }

    const auto groups = co_await raft_groups_storage::load_group_boot_states(_qp, this_shard_id());

    // Replay has written into the rows the markers of the entries it replayed, and the markers of
    // older entries were there already, so a parent's row holds every marker it applied.
    for (const auto& group : groups) {
        _resize_tracker.restore_markers(group.group_id, group.start_resize, group.end_resize_timestamp);
    }

    // Until now update() only kept the newest token metadata in _pending_tm, so that no group
    // starts before its markers are restored.
    _started = true;
    update(std::move(_pending_tm));

    // update() starts every hosted group. The rows of the others, which a crash during a teardown
    // or an older version left behind, must go before a cleanup lets their tablets return, and no
    // cleanup is served before start() returns.
    for (const auto& group : groups) {
        if (_raft_groups.contains(group.group_id)) {
            continue;
        }
        logger.info("start(): group id {} is not hosted by this shard, erasing its row", group.group_id);
        // Gives up the group's recovered entries and their segment for good: replay
        // hands entries only to a group with a row.
        if (auto node = _recovered_logs.extract(group.group_id)) {
            std::move(node.mapped().ref).take();
        }
        _resize_tracker.erase_group(group.group_id);
        co_await raft_groups_storage::erase_persisted_state(_qp, group.group_id, this_shard_id());
    }

    // Replay recovers a log only for a group with a row, and nothing erases a row
    // between replay and the scan above, so every log's group is in `groups`. The loop
    // released the logs of the groups that are not in _raft_groups, and every group
    // that is had its log handed over when update_raft_group() queued its start.
    if (!_recovered_logs.empty()) {
        on_internal_error(logger, format("start(): {} recovered raft logs left, of groups neither started nor erased",
                _recovered_logs.size()));
    }
    _seal_proposer.start();
}

future<> groups_manager::stepdown_leaders() {
    if (!_started || !_features.strongly_consistent_tables) {
        co_return;
    }
    if (_raft_groups.size() == 0) {
        logger.debug("stepdown_leaders(): no tablet raft groups on this node");
        co_return;
    }

    const auto stepdown_timeout_ticks = std::max<int64_t>(std::chrono::seconds(5) / get_tick_interval(), 1);
    size_t transferred = 0;

    logger.info("stepdown_leaders(): transferring leadership away from this node, {} raft group(s) to consider",
        _raft_groups.size());

    co_await coroutine::parallel_for_each(_raft_groups, [&] (auto& entry) -> future<> {
        auto& [gid, state] = entry;

        // The handle also pins the entry: its erase waits for the gate.
        const auto srv = try_acquire_server(state);
        if (!srv) {
            co_return;
        }
        // The other replicas see this node as alive until its transport stops, and one
        // of them would hand the leadership back to a preferred leader.
        srv->server().decline_leadership();
        if (!srv->server().is_leader()) {
            co_return;
        }

        try {
            co_await srv->server().stepdown(raft::logical_clock::duration(stepdown_timeout_ticks));
            ++transferred;
            logger.debug("stepdown_leaders(): group id {}: leadership transferred", gid);
        } catch (...) {
            logger.info("stepdown_leaders(): group id {}: failed to transfer leadership: {}",
                gid, std::current_exception());
        }
    });

    logger.info("stepdown_leaders(): transferred leadership for {} raft group(s)",
        transferred);
}

future<> groups_manager::stop_all_shards() {
    co_await container().invoke_on_all([] (groups_manager& gm) {
        gm._as.request_abort();
    });
    logger.debug("stop_all_shards(): unregistering the RPC handlers on all shards");
    co_await container().invoke_on_all(&groups_manager::uninit_messaging_service);
    logger.debug("stop_all_shards(): stopping all shards");
    co_await container().invoke_on_all(&groups_manager::stop_shard);
    logger.debug("stop_all_shards(): done");
}

future<> groups_manager::stop_shard() {
    if (!_started) {
        co_return;
    }
    logger.info("stop_shard() enter");

    co_await _seal_proposer.stop();

    // The segments must survive so replay can recover the log.
    schedule_raft_groups_deletion(group_deletion_reason::node_shutdown);

    while (!_raft_groups.empty()) {
        co_await _raft_groups.begin()->second.server_control_op.get_future();
    }
    _started = false;

    // The database outlives this object, and flushes at shutdown classify sstables.
    _db.get_tables_metadata().for_each_table([] (table_id, lw_shared_ptr<replica::table> t) {
        t->set_seal_boundaries_provider({});
    });

    logger.info("stop_shard() completed");
}

}
