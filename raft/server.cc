/*
 * Copyright (C) 2020-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#include "server.hh"

#include "utils/assert.hh"
#include "utils/error_injection.hh"
#include "utils/exceptions.hh"
#include <boost/range/adaptor/transformed.hpp>
#include <boost/range/adaptor/map.hpp>
#include <boost/range/algorithm/copy.hpp>
#include <ranges>
#include <boost/lexical_cast.hpp>
#include <seastar/core/sleep.hh>
#include <seastar/core/future-util.hh>
#include <seastar/core/shared_future.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/coroutine/exception.hh>
#include <seastar/core/pipe.hh>
#include <seastar/rpc/rpc_types.hh>
#include <absl/container/flat_hash_map.h>
#include <seastar/core/gate.hh>

#include "fsm.hh"
#include "log_indexed_container.hh"
#include "log.hh"
#include "raft.hh"

#include "utils/exceptions.hh"

using namespace std::chrono_literals;

namespace raft {

struct active_read {
    read_id id;
    index_t idx;
    seastar::promise<read_barrier_reply> promise;
    optimized_optional<abort_source::subscription> abort;
};

struct awaited_index {
    seastar::promise<> promise;
    optimized_optional<abort_source::subscription> abort;
};

struct awaited_conf_change {
    // Index of the configuration entry this change appended: the joint
    // C_old,new, whose non-joint successor is being waited for, or, when the
    // voter set is unchanged, the simple C_new itself. Every committed
    // configuration at or above it is that entry, its successor or something
    // newer, which is what lets a snapshot's own configuration say whether
    // the change went through.
    index_t conf_idx;
    seastar::promise<> promise;
    optimized_optional<abort_source::subscription> abort;
};

// Result types for do_on_leader_with_retries action lambda.
// retry_with_leader: retry on the specified leader. If the leader is the
//   same as current, waits for a tick to avoid tight loops (e.g. when a
//   transient_error redirects us back to the same node).
// retry_now: retry immediately on the current leader. The action already
//   waited for state to advance (e.g. wait_for_apply), so no tick needed.
// done: the action completed successfully, stop retrying.
struct retry_with_leader { server_id leader; };
struct retry_now {};
struct done {};
using do_on_leader_result = std::variant<retry_with_leader, retry_now, done>;

template <typename AsyncAction>
concept LeaderAction = requires(const server_id& leader, AsyncAction aa) {
    { aa(leader) } -> std::same_as<future<do_on_leader_result>>;
};

struct stop_apply_fiber{}; // exception to send when apply fiber is needs to be stopepd

// The applier fiber's pending input, published by io_fiber and by
// trigger_snapshot() for snapshot requests -- never by the applier fiber
// itself.
//
// This is state rather than a queue of messages: the pending input does
// not grow with the number of committed entries (newly committed entries
// just raise the index the applier fiber may apply up to, a newer
// snapshot replaces the older ones it subsumes), and publishing never
// blocks. The committed entries are not carried here at all, only the
// index of the last of them: the fsm log holds the entries, this tells
// the applier fiber how far it may go and it reads them from there. That
// is what keeps io_fiber going -- committing entries and notifying commit
// waiters -- while the state machine is slow or paused inside apply().
//
// Being state and not a message also means the applier fiber never has to
// take anything it cannot act on yet: when a snapshot the fsm accepted
// removed the entries it was applying, it simply waits again until that
// snapshot is published here, with nothing to hand back.

// What one round of the applier fiber's loop applies: the snapshot to load
// first, if io_fiber published one, and how far to apply after it. Both are
// taken from the mailbox before the round suspends anywhere, and the round
// works to them throughout, so that the range it applies is a range that
// existed together (see apply_entries()).
struct applier_input {
    // How far the applier fiber may apply, as of the start of the round.
    index_t apply_upto{0};
    // The snapshot to load before applying anything, if io_fiber published
    // one. It is at or below apply_upto, publish_snapshot() having carried
    // that index forward with it.
    std::optional<snapshot_descriptor> snapshot;
};

class applier_mailbox {
    // The newest snapshot received from the leader, persisted by io_fiber
    // and not yet loaded into the state machine. A newer one replaces an
    // older one that was not loaded: loading the newest puts the effects of
    // all of them in place, and io_fiber settled what each one proves about
    // the apply waiters below it when it received it (see
    // server_impl::mark_committed()).
    std::optional<snapshot_descriptor> _snapshot_to_load;
    // The highest index io_fiber reported committed and persisted (see
    // process_fsm_output()), so the entries up to it are both committed
    // and on the local disk. The applier fiber may apply up to here,
    // reading the entries from the fsm log. Only ever grows.
    index_t _stable_commit_idx{0};
    // The server found itself outside the cluster configuration: once the
    // applier fiber has applied everything committed by then, it drops the
    // remaining apply waiters -- the server may never learn the fate of
    // later entries.
    bool _drop_apply_waiters = false;
    // trigger_snapshot() asked to take a state machine snapshot.
    bool _snapshot_requested = false;

    seastar::condition_variable _changed;
    bool _stopped = false;

public:
    // The publishing side, called by io_fiber unless noted otherwise.

    // A snapshot received from the leader was persisted. It advances the
    // commit index past every entry reported committed so far (the fsm
    // accepts one only above its commit index), and those entries are gone
    // from the log with it, so it also carries the apply limit forward.
    void publish_snapshot(snapshot_descriptor snp) {
        _stable_commit_idx = std::max(_stable_commit_idx, snp.idx);
        _snapshot_to_load = std::move(snp);
        _changed.signal();
    }
    // Entries up to and including last_idx are committed and persisted.
    void publish_committed(index_t last_idx) {
        SCYLLA_ASSERT(last_idx >= _stable_commit_idx);
        _stable_commit_idx = last_idx;
        _changed.signal();
    }
    void request_drop_apply_waiters() {
        _drop_apply_waiters = true;
        _changed.signal();
    }
    // The fsm refuses entries until a snapshot shrinks its log (see
    // fsm::log_is_full()). Nothing new to apply, but the applier fiber has to
    // take that snapshot.
    void notify_log_full() {
        _changed.signal();
    }
    // Called by trigger_snapshot(), not by io_fiber.
    void request_snapshot() {
        _snapshot_requested = true;
        _changed.signal();
    }

    // Makes the current and every subsequent wait() fail with
    // stop_apply_fiber. Called on server abort.
    void stop() {
        _stopped = true;
        _changed.broken(std::make_exception_ptr(stop_apply_fiber{}));
    }

    // The applier fiber side.

    // Waits until has_work() holds, i.e. until there is something the
    // applier fiber can act on right now. The predicate is re-evaluated on
    // every publish; it reads this mailbox through the accessors below
    // together with the applier fiber's own progress, which is why the
    // caller supplies it instead of it being a member here.
    template <typename Predicate>
    future<> wait(Predicate has_work) {
        co_await _changed.when(std::move(has_work));
        if (_stopped) {
            // when() completes without checking whether the condition
            // variable was broken if the predicate already holds, so the
            // applier fiber would otherwise start working while abort() is
            // waiting for it to finish.
            co_await coroutine::return_exception(stop_apply_fiber{});
        }
    }

    const std::optional<snapshot_descriptor>& snapshot_to_load() const {
        return _snapshot_to_load;
    }
    index_t stable_commit_idx() const {
        return _stable_commit_idx;
    }
    bool drop_apply_waiters_requested() const {
        return _drop_apply_waiters;
    }
    bool snapshot_requested() const {
        return _snapshot_requested;
    }

    // Hands over what the round applies and clears the snapshot here. Called
    // right after wait() returns, with nothing suspending in between, so both
    // fields are read as of the same instant and stay valid together for the
    // whole round.
    applier_input take() {
        return applier_input{
            .apply_upto = _stable_commit_idx,
            .snapshot = std::exchange(_snapshot_to_load, std::nullopt),
        };
    }
    // Take a request the applier fiber is about to act on, clearing it here.
    bool take_drop_apply_waiters_request() {
        return std::exchange(_drop_apply_waiters, false);
    }
    bool take_snapshot_request() {
        return std::exchange(_snapshot_requested, false);
    }
};

class server_impl : public rpc_server, public server {
public:
    explicit server_impl(server_id uuid, std::unique_ptr<rpc> rpc,
        std::unique_ptr<state_machine> state_machine, std::unique_ptr<persistence> persistence,
        seastar::shared_ptr<failure_detector> failure_detector, server::configuration config,
        lw_shared_ptr<server_stats> stats);

    server_impl(server_impl&&) = delete;

    ~server_impl() {}

    // rpc_server interface
    void append_entries(server_id from, append_request append_request) override;
    void append_entries_reply(server_id from, append_reply reply) override;
    void request_vote(server_id from, vote_request vote_request) override;
    void request_vote_reply(server_id from, vote_reply vote_reply) override;
    void timeout_now_request(server_id from, timeout_now timeout_now) override;
    void read_quorum_request(server_id from, struct read_quorum read_quorum) override;
    void read_quorum_reply(server_id from, struct read_quorum_reply read_quorum_reply) override;
    future<read_barrier_reply> execute_read_barrier(server_id, seastar::abort_source* as) override;
    future<add_entry_reply> execute_add_entry(server_id from, command cmd, seastar::abort_source* as) override;
    future<add_entry_reply> execute_modify_config(server_id from,
        std::vector<config_member> add, std::vector<server_id> del, seastar::abort_source* as) override;
    future<snapshot_reply> apply_snapshot(server_id from, install_snapshot snp) override;


    // server interface
    future<> add_entry(command command, wait_type type, seastar::abort_source* as) override;
    future<> set_configuration(config_member_set c_new, seastar::abort_source* as) override;
    raft::configuration get_configuration() const override;
    bool is_configuration_committed() const override;
    future<> start() override;
    future<> abort(sstring reason) override;
    bool is_alive() const override;
    term_t get_current_term() const override;
    future<> read_barrier(seastar::abort_source* as) override;
    future<> wait_for_apply(index_t idx, seastar::abort_source* as) override;
    future<> commit_barrier(seastar::abort_source* as) override;
    void wait_until_candidate() override;
    future<> wait_election_done() override;
    future<> wait_log_idx_term(std::pair<index_t, term_t> idx_log) override;
    std::pair<index_t, term_t> log_last_idx_term() override;
    void elapse_election() override;
    bool is_leader() override;
    raft::server_id current_leader() const override;
    void set_priority_members(std::vector<server_id> members) override;
    void decline_leadership() override;
    void tick() override;
    raft::server_id id() const override;
    future<> stepdown(logical_clock::duration timeout, server_id target) override;
    future<> modify_config(std::vector<config_member> add, std::vector<server_id> del, seastar::abort_source* as) override;
    future<entry_id> add_entry_on_leader(command command, seastar::abort_source* as, term_t append_in_term);
    server_status get_status() const override;
    size_t max_command_size() const override;
private:
    seastar::condition_variable _events;

    std::unique_ptr<rpc> _rpc;
    std::unique_ptr<state_machine> _state_machine;
    std::unique_ptr<persistence> _persistence;
    seastar::shared_ptr<failure_detector> _failure_detector;
    // Private unless the creator passed a shared instance, see create_server().
    lw_shared_ptr<server_stats> _stats;
    // Protocol deterministic finite-state machine
    std::unique_ptr<fsm> _fsm;
    // id of this server
    server_id _id;
    // Human-readable tag for log messages
    sstring _tag;
    server::configuration _config;
    std::optional<promise<>> _stepdown_promise;
    std::optional<shared_promise<>> _leader_promise;
    std::optional<awaited_conf_change> _non_joint_conf_commit_promise;
    std::optional<shared_promise<>> _state_change_promise;
    // Index of the last entry applied to `_state_machine`.
    index_t _applied_idx;
    // The commit index start() waited to be applied before returning. Only
    // for the block_raft_io_fiber_commit_past_start injection.
    index_t _start_commit_idx;
    // Index of the last persisted snapshot descriptor.
    index_t _snapshot_desc_idx;
    std::list<active_read> _reads;
    std::multimap<index_t, awaited_index> _awaited_indexes;
    // Like _awaited_indexes, for the commit index.
    std::multimap<index_t, awaited_index> _awaited_commit_indexes;

    // Set to abort reason when abort() is called
    std::optional<sstring> _aborted;

    // Becomes true during start(), becomes false on abort() or a background error
    bool _is_alive = false;

    // Signaled when _snapshot_desc_idx is changed
    condition_variable _snapshot_desc_idx_changed;

    // The io_fiber -> applier fiber hand-off, see the class comment.
    applier_mailbox _applier_mailbox;

    struct op_status {
        // The term the entry was added with. For an apply waiter, term_t{0}
        // once io_fiber has seen the entry committed with that term (see
        // mark_committed()): a leader has a term of at least 1, so no entry
        // is ever added with term 0, and the term of a committed entry is
        // final. Kept in the term itself because op_status has no padding
        // to spare for a flag.
        term_t term;
        promise<> done; // notify when done here
        optimized_optional<seastar::abort_source::subscription> abort; // abort subscription
    };

    // Waiters for entry commit/apply status, indexed by entry index.
    using waiter_queue = log_indexed_container<op_status>;

    // Entries that have a waiter that needs to be notified when the
    // respective entry is known to be committed.
    // Waiters are inserted by wait_for_entry() and dropped by io_fiber as soon
    // as the fsm reports the entry committed, independently of the applier
    // fiber's progress (abort() fails whatever is left). Dropping the waiters
    // in a single fiber, in commit order, is what maintains the ordering
    // invariant asserted in notify_commit_waiters().
    waiter_queue _awaited_commits;

    // Entries that have a waiter that needs to be notified after
    // the respective entry is applied.
    // Waiters are inserted by wait_for_entry() and dropped by the applier
    // fiber, in apply order (abort() fails whatever is left). io_fiber only
    // settles which of them are committed, marking each with term_t{0} (see
    // mark_committed()); every waiter here is either marked, committed with
    // the term it expected, or of an unknown fate, never of an entry known to
    // have been replaced.
    waiter_queue _awaited_applies;

    // Maps each destination to the abort_source of the currently active
    // snapshot transfer.  The abort_source itself lives on the coroutine
    // frame of the background transfer (see send_snapshot), so its
    // lifetime is guaranteed.  abort_snapshot_transfer(s) can signal it
    // and erase the entry synchronously, freeing the slot for immediate
    // reuse in the same process_fsm_output call.
    std::unordered_map<server_id, seastar::abort_source*> _snapshot_abort_sources;

    // Gate that tracks all in-flight snapshot transfer coroutines.
    // Closed in abort() to wait for them to finish.
    seastar::gate _snapshot_gate;

    // The optional is engaged when incoming snapshot is received
    // And the promise signalled when it is successfully applied or there was an error
    std::unordered_map<server_id, promise<snapshot_reply>> _snapshot_application_done;

    struct append_request_queue {
        size_t count = 0;
        future<> f = make_ready_future<>();
    };
    absl::flat_hash_map<server_id, append_request_queue> _append_request_status;

    // Notifies the commit waiters for the given committed entries. The terms
    // travel with the ids, so this does not need the entries to still be in
    // the fsm log.
    void notify_commit_waiters(const entry_id_range& ids);

    // Settles the fate of the apply waiters for the given committed entries
    // while their terms are still known: the waiters whose term matches are
    // marked committed, the rest are dropped, their entries having been
    // replaced. Called by io_fiber alongside notify_commit_waiters(); the
    // applier fiber then resolves the marked ones, whether it gets to apply
    // the entries or a snapshot replaces them first.
    void mark_committed(const entry_id_range& ids);

    // Marks committed the apply waiters at or below the snapshot index whose
    // term is the snapshot's: the leader of that term added both the entry
    // and the snapshot's last entry, and the latter is committed, so the
    // former is too (Log Matching). Called by io_fiber when it receives a
    // snapshot, while the snapshot's term is at hand.
    void mark_committed(const snapshot_descriptor& snp);

    // Drop waiters that we lost track of, can happen due to a snapshot transfer,
    // or a leader removed from cluster while some entries added on it are uncommitted.
    // When `snp` is provided (snapshot transfer case), only waiters up to the
    // snapshot index are dropped, and those whose term matches the snapshot
    // term are resolved successfully instead, since the snapshot-term match
    // proves they were committed and included in the snapshot (by the Log
    // Matching Property).
    void drop_commit_waiters(const snapshot_descriptor* snp = nullptr);

    // The body shared by the above and by the applier fiber, which uses it
    // both to notify the waiters of the entries it has applied and to settle
    // the rest when it will not apply any more of them. Resolves the
    // waiters at or below `upto` and leaves those above it queued, each
    // successfully if `committed(status)` holds and with
    // commit_status_unknown otherwise.
    template <typename Committed>
    void resolve_waiters(waiter_queue& waiters, index_t upto, Committed committed);

    // Wake up all waiter that wait for entries with idx smaller of equal to the one provided
    // to be applied.
    void signal_applied();
    // The same for waiters on the commit index.
    void signal_committed();

    // Processes FSM output by doing the following steps in order:
    //  - persist the current term and vote
    //  - persist unstable log entries on disk.
    //  - send out messages
    future<> process_fsm_output(index_t& stable_idx, fsm_output&&);

    // Processes new FSM outputs as they appear.
    future<> io_fiber(index_t stable_idx);

    // This fiber runs in the background and applies committed entries.
    future<> applier_fiber();

    template <typename Message> void send_message(server_id id, Message m);

    // Abort all snapshot transfer.
    // Called when a server id is out of the configuration
    void abort_snapshot_transfer(server_id id);

    // Abort all snapshot transfers.
    // Called when no longer a leader or on shutdown
    void abort_snapshot_transfers();

    // Send snapshot in the background and notify FSM about the result.
    void send_snapshot(server_id dst, install_snapshot&& snp);

    future<> _applier_status = make_ready_future<>();
    future<> _io_status = make_ready_future<>();

    // Server address set to be used by RPC module to maintain its address
    // mappings.
    // Doesn't really correspond to any configuration, neither
    // committed, nor applied. This is just an artificial address set
    // meant entirely for RPC purposes and is constructed from the last
    // configuration entry in the log (prior to sending out the messages in the
    // `io_fiber`) as follows:
    // * If the config is non-joint, it's the current configuration.
    // * If the config is joint, it's defined as a union of current and
    //   previous configurations.
    //   The motivation behind this is that server should have a collective
    //   set of addresses from both leaving and joining nodes before
    //   sending the messages, because it may send to both types of nodes.
    // After the new address set is built the diff between the last rpc config
    // observed by the `server_impl` instance and the one obtained from the last
    // conf entry is calculated. The diff is used to maintain rpc state for
    // joining and leaving servers.
    server_address_set _current_rpc_config;
    const server_address_set& get_rpc_config() const;
    // Per-item updates to rpc config.
    void add_to_rpc_config(server_address srv);
    void remove_from_rpc_config(const server_address& srv);

    future<> wait_for_leader(seastar::abort_source* as, bool reset) override;

    future<> wait_for_state_change(seastar::abort_source* as) override;

    virtual future<bool> trigger_snapshot(seastar::abort_source* as) override;

    // Get "safe to read" index from a leader
    future<read_barrier_reply> get_read_idx(server_id leader, seastar::abort_source* as);
    // Wait for an entry with a specific term to get committed or
    // applied locally.
    future<> wait_for_entry(entry_id eid, wait_type type, seastar::abort_source* as);

    // Establishes what became of `eid`, which is at or below the commit
    // index. Returns nullopt when the entry is still in the log with the term
    // the caller expects, and the index of the snapshot that subsumed it when
    // it is gone but known to have committed and to be included there. Throws
    // dropped_entry when a leadership change replaced it, and
    // commit_status_unknown when nothing left can say which entry committed at
    // that index; counts the waiter either way.
    //
    // A truncated entry is judged by the last snapshot's term. If it equals
    // eid.term we can deduce that eid committed at eid.idx and not some other
    // entry: let snap_idx be the last snapshot index (snap_idx >= eid.idx) and
    // consider the entry committed at snap_idx, whose term is the snapshot's.
    // If eid.term equals it, that entry was created by the same leader as eid.
    // A leader doesn't replace an entry it previously appended, so when it
    // appended the snap_idx entry the entry at eid.idx was still eid. By the
    // Log Matching Property every log that had (snap_idx, snap_term) also had
    // eid, so the snapshot includes it.
    std::optional<index_t> committed_entry_fate(entry_id eid);
    // Wait for the local commit index to reach idx, however far behind the
    // state machine is.
    future<> wait_for_commit(index_t idx, abort_source*);
    // The read index of a read barrier: the leader's commit index, once the
    // leader confirmed it is still the leader. Waits for the local applier
    // while the leader isn't ready to answer, or for the local commit index
    // if commit_only is set.
    future<index_t> get_read_barrier_idx(seastar::abort_source* as, bool commit_only);

    void check_not_aborted();
    // The state machine cannot be used after it's aborted.
    // This getter either returns the state machine, or throws
    // abort_requested_exception if it has been aborted.
    state_machine& usable_state_machine();
    void handle_background_error(const char* fiber_name);

    // Triggered on the next tick, used to delay retries in add_entry, modify_config, read_barrier.
    std::optional<shared_promise<>> _tick_promise;
    future<> wait_for_next_tick(seastar::abort_source* as);


    seastar::named_gate _do_on_leader_gate;
    // Call a function on a current leader until it returns done{}.
    // Handles aborts and leader changes, adds a delay between
    // iterations to protect against tight loops.
    template <LeaderAction AsyncAction>
    future<> do_on_leader_with_retries(seastar::abort_source* as, AsyncAction&& action);

    // Makes the order in which callers enter add_entry() the order in which their
    // entries are appended to the log. Taken only on the non-forwarding path.
    seastar::semaphore _add_entry_admission{1};

    future<> override_snapshot_thresholds();

    friend std::ostream& operator<<(std::ostream& os, const server_impl& s);
};

server_impl::server_impl(server_id uuid, std::unique_ptr<rpc> rpc,
        std::unique_ptr<state_machine> state_machine, std::unique_ptr<persistence> persistence,
        seastar::shared_ptr<failure_detector> failure_detector, server::configuration config,
        lw_shared_ptr<server_stats> stats) :
                    _rpc(std::move(rpc)), _state_machine(std::move(state_machine)),
                    _persistence(std::move(persistence)), _failure_detector(failure_detector),
                    _stats(stats ? std::move(stats) : make_lw_shared<server_stats>()),
                    _id(uuid), _tag(config.tag.empty() ? format("{}", uuid) : std::move(config.tag)),
                    _config(config),
                    _do_on_leader_gate("raft::server_impl::do_on_leader_gate")
{
    set_rpc_server(_rpc.get());
    if (_config.snapshot_threshold_log_size > _config.max_log_size) {
        throw config_error(fmt::format("[{}] snapshot_threshold_log_size ({}) must not be greater than max_log_size ({})",
            _id, _config.snapshot_threshold_log_size, _config.max_log_size));
    }
    if (_config.snapshot_trailing_size > _config.snapshot_threshold_log_size) {
        throw config_error(fmt::format("[{}] snapshot_trailing_size ({}) must not be greater than snapshot_threshold_log_size ({})",
                                       _id, _config.snapshot_trailing_size, _config.snapshot_threshold_log_size));
    }
    if (_config.max_command_size > _config.max_log_size - _config.snapshot_trailing_size) {
        throw config_error(fmt::format(
            "[{}] max_command_size ({}) must not be greater than "
            "max_log_size - snapshot_trailing_size ({} - {} = {})",
            _id,
            _config.max_command_size,
            _config.max_log_size, _config.snapshot_trailing_size,
            _config.max_log_size - _config.snapshot_trailing_size));
    }
}

future<> server_impl::start() {
    auto [term, vote] = co_await _persistence->load_term_and_vote();
    auto snapshot  = co_await _persistence->load_snapshot_descriptor();
    auto log_entries = co_await _persistence->load_log();
    auto log = raft::log(snapshot, std::move(log_entries), _config.max_command_size);
    auto commit_idx = co_await _persistence->load_commit_idx();
    // The sole voter of a non-joint configuration can only be succeeded as
    // leader by itself: non-voters do not vote, so every candidate needs its
    // vote, which it grants only to a log at least as complete as its own.
    // So nothing in its log can be lost, and it commits all of it once it
    // becomes leader. Treat the whole log as committed from the start, so
    // that the entries past the persisted commit index are applied before
    // start() returns, with the rest of the replay, rather than later by the
    // applier fiber on its own.
    if (const auto& cfg = log.get_configuration(); !cfg.is_joint() && raft::configuration::voter_count(cfg.current) == 1 && cfg.can_vote(_id)) {
        if (const auto last_idx = log.last_idx(); last_idx > commit_idx) {
            commit_idx = last_idx;
            // As on a running server, where the io fiber stores a commit index
            // before the entries it covers are handed to the applier.
            co_await _persistence->store_commit_idx(commit_idx);
        }
    }
    raft::configuration rpc_config = log.get_configuration();
    index_t stable_idx = log.stable_idx();
    logger.trace("[{}] start raft instance: snapshot id={} commit index={} last stable index={}", _tag, snapshot.id, commit_idx, stable_idx);
    if (commit_idx > stable_idx) {
        on_internal_error(logger, "Raft init failed: committed index cannot be larger then persisted one");
    }

    // Set up the fsm-level lease configuration, if LeaseGuard is configured for
    // this server. The clock is owned by the caller via _config and must outlive
    // the fsm, which only holds a reference to it.
    std::optional<fsm_config::leaseguard_config> fsm_leaseguard;
    if (_config.leaseguard) {
        fsm_leaseguard.emplace(fsm_config::leaseguard_config{
            .clock = _config.leaseguard->clock.get(),
            .delta = _config.leaseguard->delta,
            .enabled = _config.leaseguard->enabled,
        });
    }

    _fsm = std::make_unique<fsm>(_id, _tag, term, vote, std::move(log), commit_idx, *_failure_detector,
                                 fsm_config {
                                     .append_request_threshold = _config.append_request_threshold,
                                     .max_log_size = _config.max_log_size,
                                     // A follower has to be able to hold everything a leader
                                     // may have admitted plus its own trailing entries, which
                                     // the leader may already have dropped.
                                     .max_follower_log_size = _config.max_log_size + _config.snapshot_trailing_size,
                                     .enable_prevoting = _config.enable_prevoting,
                                     .fast_bootstrap_seed = _config.fast_bootstrap_seed,
                                     .leaseguard = fsm_leaseguard,
                                     .priority_members = _config.priority_members
                                 },
                                 _events, *_stats);

    _applied_idx = index_t{0};
    _snapshot_desc_idx = index_t{0};
    if (snapshot.id) {
        co_await _state_machine->load_snapshot(snapshot.id);
        _snapshot_desc_idx = _applied_idx = snapshot.idx;
    }

    if (!rpc_config.current.empty()) {
        // Update RPC address map from the latest configuration (either from
        // the log or the snapshot)
        //
        // Account both for current and previous configurations since
        // the last configuration idx can point to the joint configuration entry.
        rpc_config.current.merge(rpc_config.previous);
        for (const auto& s: rpc_config.current) {
            add_to_rpc_config(s.addr);
        }
        _rpc->on_configuration_change(get_rpc_config(), {});
    }

    _is_alive = true;
    _start_commit_idx = commit_idx;

    // start fiber to persist entries added to in-memory log
    _io_status = io_fiber(stable_idx);
    // start fiber to apply committed entries
    _applier_status = applier_fiber();

    // Wait for all committed entries to be applied before returning
    // to make sure that the user's state machine is up-to-date.
    co_await wait_for_apply(commit_idx, nullptr);

    co_return;
}

future<> server_impl::wait_for_next_tick(seastar::abort_source* as) {
    check_not_aborted();

    if (!_tick_promise) {
        _tick_promise.emplace();
    }
    try {
        co_await (as ? _tick_promise->get_shared_future(*as) : _tick_promise->get_shared_future());
    } catch (abort_requested_exception&) {
        throw request_aborted(format("Aborted while waiting for next tick on server: {}, latest applied entry: {}", _id, _applied_idx));
    }
}

future<> server_impl::wait_for_leader(seastar::abort_source* as, bool reset) {
    check_not_aborted();

    if (reset) {
        _fsm->forget_leader();
    }
    if (_fsm->current_leader()) {
        co_return;
    }

    logger.trace("[{}] the leader is unknown, waiting through uncertainty", _tag);
    _fsm->ping_leader();
    if (!_leader_promise) {
        _leader_promise.emplace();
    }

    try {
        co_await (as ? _leader_promise->get_shared_future(*as) : _leader_promise->get_shared_future());
    } catch (abort_requested_exception&) {
        throw request_aborted(format("Aborted while waiting for leader on server: {}, latest applied entry: {}", _id, _applied_idx));
    }
}

future<> server_impl::wait_for_state_change(seastar::abort_source* as) {
    check_not_aborted();

    if (!_state_change_promise) {
        _state_change_promise.emplace();
    }

    try {
        co_await (as ? _state_change_promise->get_shared_future(*as) : _state_change_promise->get_shared_future());
    } catch (abort_requested_exception&) {
        throw request_aborted(fmt::format(
            "Aborted while waiting for state change on server: {}, latest applied entry: {}, current state: {}", _id, _applied_idx, _fsm->current_state()));
    }
}

future<bool> server_impl::trigger_snapshot(seastar::abort_source* as) {
    check_not_aborted();

    if (_applied_idx <= _snapshot_desc_idx) {
        logger.debug(
            "[{}] trigger_snapshot: last persisted snapshot descriptor index is up-to-date"
            ", applied index: {}, persisted snapshot descriptor index: {}, last fsm log index: {}"
            ", last fsm snapshot index: {}", _tag, _applied_idx, _snapshot_desc_idx,
            _fsm->log_last_idx(), _fsm->log_last_snapshot_idx());
        co_return false;
    }

    // The applier fiber takes the snapshot after applying everything
    // pending in the mailbox, so the snapshot index is at least the
    // applied index as of now.
    _applier_mailbox.request_snapshot();

    // Wait for persisted snapshot index to catch up to this index.
    auto awaited_idx = _applied_idx;

    logger.debug("[{}] snapshot request waiting for index {}", _tag, awaited_idx);

    try {
        optimized_optional<abort_source::subscription> sub;
        if (as) {
            as->check();
            sub = as->subscribe([this] () noexcept { _snapshot_desc_idx_changed.broadcast(); });
            SCYLLA_ASSERT(sub); // due to `check()` above
        }
        co_await _snapshot_desc_idx_changed.when([this, as, awaited_idx] {
            return (as && as->abort_requested()) || awaited_idx <= _snapshot_desc_idx;
        });
        if (as) {
            as->check();
        }
    } catch (abort_requested_exception&) {
        throw request_aborted(
            format("Aborted in snapshot trigger waiting for index: {}, last persisted snapshot descriptor idx: {}, on server: {}, latest applied entry: {}",
                   awaited_idx,
                   _snapshot_desc_idx,
                   _id,
                   _applied_idx));
    } catch (seastar::broken_condition_variable&) {
        throw request_aborted(format("Condition variable is broken in snapshot trigger waiting for index: {}, last persisted snapshot descriptor idx: {}, on "
                                     "server: {}, latest applied entry: {}",
                                     awaited_idx,
                                     _snapshot_desc_idx,
                                     _id,
                                     _applied_idx));
    }

    logger.debug(
        "[{}] snapshot request satisfied, awaited index {}, persisted snapshot descriptor index: {}"
        ", current applied index {}, last fsm log index {}, last fsm snapshot index {}",
        _tag, awaited_idx, _snapshot_desc_idx, _applied_idx,
        _fsm->log_last_idx(), _fsm->log_last_snapshot_idx());

    co_return true;
}

std::optional<index_t> server_impl::committed_entry_fate(entry_id eid) {
    auto term = _fsm->log_term_for(eid.idx);
    if (!term) {
        auto snap_idx = _fsm->log_last_snapshot_idx();
        auto snap_term = _fsm->log_term_for(snap_idx);
        SCYLLA_ASSERT(snap_term);
        SCYLLA_ASSERT(snap_idx >= eid.idx);
        if (snap_term != eid.term) {
            logger.trace("[{}] wait_for_entry {}.{}: entry got truncated away", _tag, eid.term, eid.idx);
            // No result to give: the entry is gone and the snapshot that
            // replaced it cannot say whether it was this entry that committed
            // at its index.
            _stats->waiters_dropped++;
            throw commit_status_unknown();
        }
        logger.trace("[{}] wait_for_entry {}.{}: entry got truncated away, but has the snapshot's term"
                     " (snapshot index: {})", _tag, eid.term, eid.idx, snap_idx);
        return snap_idx;
    }
    if (*term != eid.term) {
        // Between the times the entry was submitted and committed there was a
        // leadership change and the entry was replaced.
        _stats->waiters_awoken++;
        throw dropped_entry();
    }
    return std::nullopt;
}

future<> server_impl::wait_for_entry(entry_id eid, wait_type type, seastar::abort_source* as) {
    // The entry may have been already committed and even applied
    // in case it was forwarded to the leader. In this case
    // waiting for it is futile.
    if (eid.idx <= _fsm->commit_idx()) {
        if ((type == wait_type::committed) ||
            (type == wait_type::applied && eid.idx <= _applied_idx)) {

            // Throws unless the entry committed at its index; which of the
            // two ways it did is of no interest here, the caller is waiting
            // for no more than this.
            (void)committed_entry_fate(eid);
            _stats->waiters_awoken++;
            co_return;
        }

        // An apply waiter for an entry that is committed but not applied
        // yet. The term is checked here, while the entry is still in the
        // log, and the waiter is registered below already marked -- the same
        // mark io_fiber's mark_committed() gives, whether it has been past
        // this entry already or has yet to report it.
        if (auto snap_idx = committed_entry_fate(eid)) {
            // Gone from the log, but included in that snapshot, so it is
            // applied once the applier fiber has loaded it -- there is
            // nothing left to register a waiter against. The bound is that
            // snapshot rather than whichever is current when the applier
            // fiber gets that far.
            logger.trace("[{}] wait_for_entry {}.{}: waiting for the snapshot at {} to be applied",
                    _tag, eid.term, eid.idx, *snap_idx);
            co_await wait_for_apply(*snap_idx, as);
            co_return;
        }
    }

    check_not_aborted();

    if (as && as->abort_requested()) {
        throw request_aborted(format(
                "Abort requested before waiting for entry with idx: {}, term: {}; last committed entry: {}, last applied entry: {}",
                eid.idx, eid.term, _fsm->commit_idx(), _applied_idx));
    }

    auto& container = type == wait_type::committed ? _awaited_commits : _awaited_applies;
    logger.trace("[{}] waiting for entry {}.{}", _tag, eid.term, eid.idx);

    // Only an apply waiter gets here for a committed entry, its term checked
    // above; it is registered marked, as mark_committed() would have left it.
    const term_t waiter_term = eid.idx <= _fsm->commit_idx() ? term_t{0} : eid.term;

    // Check for an existing entry with the same index.
    // This can happen when a leadership change causes a new entry to be
    // proposed at the same index with a different term.
    auto* existing = container.find(eid.idx);
    if (existing) {
        // No two leaders can exist with the same term. A marked waiter sits
        // at a committed index, and a second waiter for a committed index is
        // settled by committed_entry_fate() above before it gets here.
        SCYLLA_ASSERT(existing->term != term_t{0} && existing->term != eid.term);

        auto term_of_commit_idx = *_fsm->log_term_for(_fsm->commit_idx());
        if (existing->term > eid.term) {
            if (term_of_commit_idx > eid.term) {
                // There are some entries committed with a term
                // bigger than ours, our entry must have been
                // already dropped (see 3.6.2 "Committing entries
                // from previous terms").
                _stats->waiters_awoken++;
                throw dropped_entry();
            } else {
                // Our entry might still get committed if another
                // leader is elected with an older log tail, but oh
                // well, we can't wait for two entries with the same
                // index and see which one wins, keep waiting for
                // an entry with a bigger term and hope that the
                // newly elected leader will have a newer log tail.
                _stats->waiters_dropped++;
                throw commit_status_unknown();
            }
        }
        // Let's replace an older-term entry with a newer-term one.
        auto prev_wait = std::move(*existing);
        *existing = op_status{waiter_term, promise<>()};
        // Set the status of the replaced entry. Same reasoning
        // applies for choosing the right exception status as earlier.
        if (term_of_commit_idx > prev_wait.term) {
            prev_wait.done.set_exception(dropped_entry{});
            _stats->waiters_awoken++;
        } else {
            prev_wait.done.set_exception(commit_status_unknown{});
            _stats->waiters_dropped++;
        }
    }

    // Get a reference to the entry: either the in-place replacement above,
    // or a new entry at the corresponding slot.
    auto& status = existing ? *existing : container.emplace(eid.idx, op_status{waiter_term, promise<>()});
    if (as) {
        status.abort = as->subscribe([this, &container, idx = eid.idx, term = eid.term] noexcept {
            auto ex = request_aborted(format(
                    "Abort requested while waiting for entry with idx: {}, term: {}; last committed entry: {}, last applied entry: {}",
                    idx, term, _fsm->commit_idx(), _applied_idx));
            // extract() moves the op_status out of the container, and with it
            // the subscription whose callback we are in. The captures live in
            // that subscription, so none of them may be touched afterwards -
            // hence the exception is constructed above, before the extraction.
            container.extract(idx).done.set_exception(std::move(ex));
        });
        SCYLLA_ASSERT(status.abort);
    }
    co_await status.done.get_future();
    logger.trace("[{}] done waiting for {}.{}", _tag, eid.term, eid.idx);
    co_return;
}

future<entry_id> server_impl::add_entry_on_leader(command cmd, seastar::abort_source* as, term_t append_in_term) {
    co_await utils::get_local_injector().inject("block_raft_add_entry_before_waiting_for_memory",
            utils::wait_for_message(std::chrono::minutes(5)));

    // Wait for sufficient memory to become available
    fsm::memory_permit memory_permit;
    try {
        memory_permit = co_await _fsm->wait_for_memory_permit(as,
                log::memory_usage_of(cmd, _config.max_command_size));
    } catch (semaphore_aborted&) {
        throw request_aborted(
            format("Semaphore aborted while waiting for memory availability for adding entry on leader in term: {}, on server: {}, current term: {}",
                    append_in_term,
                    _id,
                    _fsm->get_current_term()));
    }
    if (append_in_term != _fsm->get_current_term()) [[unlikely]] {
        // Throw an exception and refuse to append if the term has changed
        // since the beginning of the server::add_entry call, in order to
        // uphold the guarantee in the add_entry contract. This can happen
        // due to a different node becoming a leader, but also may happen
        // due to circumstances where leadership ultimately stays on the
        // same node, e.g. if a different node becomes a leader for a while
        // or after a network partition. This may lead to a slightly confusing
        // error message, but it beats adding a new error variant for this
        // case only.
        co_await coroutine::return_exception(raft::not_a_leader(_fsm->current_leader()));
    }
    // The memory permit wait looks at `as` only while it blocks. An abort
    // requested before or after it must still keep the entry out of the log.
    if (as && as->abort_requested()) [[unlikely]] {
        co_await coroutine::return_exception(request_aborted(format(
                "Abort requested before appending entry on leader in term: {}, on server: {}",
                append_in_term, _id)));
    }
    logger.trace("[{}] adding entry after waiting for memory permit", _tag);

    const log_entry& e = _fsm->add_entry(std::move(cmd));
    memory_permit.release();
    co_return entry_id{.term = e.term, .idx = e.idx};
}

future<add_entry_reply> server_impl::execute_add_entry(server_id from, command cmd, seastar::abort_source* as) {
    if (from != _id && !_fsm->get_configuration().contains(from)) {
        // Do not accept entries from servers removed from the
        // configuration.
        co_return add_entry_reply{not_a_member{format("Add entry from {} was discarded since "
                                                         "it is not part of the configuration", from)}};
    }
    logger.trace("[{}] adding a forwarded entry from {}", _tag, from);
    try {
        // On the forwarding path, we don't give guarantees about entry being
        // appended in a given term, so the check against `append_in_term`
        // is technically not needed. However, making this parameter mandatory
        // makes the implementation of `add_entry_on_leader` a bit simpler,
        // and the check fails in rather rare circumstances so it is rather harmless.
        co_return add_entry_reply{co_await add_entry_on_leader(std::move(cmd), as, _fsm->get_current_term())};
    } catch (raft::not_a_leader& e) {
        co_return add_entry_reply{transient_error{std::current_exception(), e.leader}};
    }
}

template <LeaderAction AsyncAction>
future<> server_impl::do_on_leader_with_retries(seastar::abort_source* as, AsyncAction&& action) {
    server_id leader = _fsm->current_leader();

    check_not_aborted();
    auto gh = _do_on_leader_gate.hold();

    while (true) {
        if (as && as->abort_requested()) {
            throw request_aborted(format("Request aborted while performing action on leader, current leader: {}",
                                         leader ? leader.to_sstring() : "unknown"));
        }
        check_not_aborted();
        if (leader == server_id{}) {
            co_await wait_for_leader(as, false);
            leader = _fsm->current_leader();
            continue;
        }
        auto result = co_await action(leader);
        if (std::holds_alternative<done>(result)) {
            break;
        }
        if (const auto* r = std::get_if<retry_with_leader>(&result)) {
            if (r->leader && r->leader == leader) {
                // The action redirected us back to the same leader.
                // Wait for a tick to avoid tight loops — this can happen
                // if the server responds with a transient_error pointing
                // to itself and we haven't learned of a new leader yet.
                co_await wait_for_next_tick(as);
                leader = server_id{};
            } else {
                leader = r->leader;
            }
        }
        // retry_now: just loop back immediately
    }
}

future<> server_impl::add_entry(command command, wait_type type, seastar::abort_source* as) {
    if (command.size() > _config.max_command_size) {
        logger.trace("[{}] add_entry command size exceeds the limit: {} > {}",
                     _tag, command.size(), _config.max_command_size);
        throw command_is_too_big_error(command.size(), _config.max_command_size);
    }
    _stats->add_command++;

    check_not_aborted();

    logger.trace("[{}] an entry is submitted", _tag);
    if (!_config.enable_forwarding) {
        if (const auto leader = _fsm->current_leader(); leader != _id) {
            throw not_a_leader{leader};
        }
        entry_id eid;
        {
            // Taken before the first await which can reorder callers, released before
            // waiting for the entry. See _add_entry_admission.
            // Similarly, append_in_term needs to be acquired before the first
            // await in order to protect the entry from being appended in an
            // unwanted term.
            term_t append_in_term = _fsm->get_current_term();
            auto f_admission = co_await coroutine::as_future(as
                    ? get_units(_add_entry_admission, 1, *as)
                    : get_units(_add_entry_admission, 1));
            if (f_admission.failed()) {
                auto eptr = f_admission.get_exception();
                if (try_catch<seastar::abort_requested_exception>(eptr) != nullptr) {
                    co_await coroutine::return_exception(raft::request_aborted(format(
                            "Aborted while waiting for add_entry admission on server {}, last committed entry: {}",
                            _id, _fsm->commit_idx())));
                } else {
                    co_await coroutine::return_exception_ptr(eptr);
                }
            }
            eid = co_await add_entry_on_leader(std::move(command), as, append_in_term);
        }
        co_await utils::get_local_injector().inject("block_raft_add_entry_before_wait_for_entry",
                utils::wait_for_message(std::chrono::minutes(5)));
        co_return co_await wait_for_entry(eid, type, as);
    }

    co_await do_on_leader_with_retries(as, [&](const server_id& leader) -> future<do_on_leader_result> {
        auto reply = co_await [&]() -> future<add_entry_reply> {
            if (leader == _id) {
                logger.trace("[{}] an entry proceeds on a leader", _tag);
                // Make a copy of the command since we may still
                // retry and forward it.
                co_return co_await execute_add_entry(leader, command, as);
            } else {
                logger.trace("[{}] forwarding the entry to {}", _tag, leader);
                try {
                    co_return co_await _rpc->send_add_entry(leader, command);
                } catch (const transport_error& e) {
                    logger.trace("[{}] send_add_entry on {} resulted in {}; "
                                 "rethrow as commit_status_unknown", _tag, leader, e);
                    throw raft::commit_status_unknown();
                }
            }
        }();
        if (std::holds_alternative<raft::entry_id>(reply)) {
            co_await wait_for_entry(std::get<raft::entry_id>(reply), type, as);
            co_return done{};
        }
        if (std::holds_alternative<raft::commit_status_unknown>(reply)) {
            // It should be impossible to obtain `commit_status_unknown` here
            // because neither `execute_add_entry` nor `send_add_entry` wait for the entry
            // to be committed/applied.
            on_internal_error(logger, "add_entry: `execute_add_entry` or `send_add_entry`"
                                      " returned `commit_status_unknown`");
        }
        if (std::holds_alternative<not_a_member>(reply)) {
            co_await coroutine::return_exception(std::get<not_a_member>(reply));
        }
        const auto& e = std::get<transient_error>(reply);
        logger.trace("[{}] got {}", _tag, e);
        co_return retry_with_leader{e.leader};
    });
}

future<add_entry_reply> server_impl::execute_modify_config(server_id from,
    std::vector<config_member> add, std::vector<server_id> del, seastar::abort_source* as) {

    if (from != _id && !_fsm->get_configuration().contains(from)) {
        // Do not accept entries from servers removed from the
        // configuration.
        co_return add_entry_reply{not_a_member{format("Modify config from {} was discarded since "
                                                         "it is not part of the configuration", from)}};
    }
    try {
        // Wait for a new slot to become available
        auto cfg = get_configuration().current;
        for (auto& s : add) {
            logger.trace("[{}] adding server {} as {}", _tag, s.addr.id,
                    s.can_vote? "voter" : "non-voter");
            auto it = cfg.find(s);
            if (it == cfg.end()) {
                cfg.insert(s);
            } else if (it->can_vote != s.can_vote) {
                cfg.erase(s);
                cfg.insert(s);
                logger.trace("[{}] server {} already in configuration now {}",
                        _tag, s.addr.id, s.can_vote? "voter" : "non-voter");
            } else {
                logger.warn("[{}] the server {} already exists in configuration as {}",
                        _tag, s.addr.id, s.can_vote? "voter" : "non-voter");
            }
        }
        for (auto& to_remove: del) {
            logger.trace("[{}] removing server {}", _tag, to_remove);
            // erase(to_remove) only available from C++23
            auto it = cfg.find(to_remove);
            if (it != cfg.end()) {
                cfg.erase(it);
            }
        }
        co_await set_configuration(cfg, as);

        // `modify_config` doesn't actually need the entry id for anything
        // but we reuse the `add_entry` RPC verb which requires it.
        co_return add_entry_reply{entry_id{}};
    } catch (raft::error& e) {
        if (is_uncertainty(e)) {
            // Although modify_config() is safe to retry, preserve
            // information that the entry may already have been
            // committed in the return value.
            co_return add_entry_reply{commit_status_unknown()};
        }
        if (const auto* ex = dynamic_cast<const not_a_leader*>(&e)) {
            co_return add_entry_reply{transient_error{std::current_exception(), ex->leader}};
        }
        if (dynamic_cast<const dropped_entry*>(&e)) {
            co_return add_entry_reply{transient_error{std::current_exception(), {}}};
        }
        if (dynamic_cast<const conf_change_in_progress*>(&e)) {
            co_return add_entry_reply{transient_error{std::current_exception(), {}}};
        }
        throw;
    }
}

future<> server_impl::modify_config(std::vector<config_member> add, std::vector<server_id> del, seastar::abort_source* as) {
    check_not_aborted();

    utils::get_local_injector().inject("raft/throw_commit_status_unknown_in_modify_config", [] {
        throw raft::commit_status_unknown();
    });

    if (!_config.enable_forwarding) {
        const auto leader = _fsm->current_leader();
        if (leader != _id) {
            throw not_a_leader{leader};
        }
        auto reply = co_await execute_modify_config(leader, std::move(add), std::move(del), as);
        if (std::holds_alternative<raft::entry_id>(reply)) {
            co_return;
        }
        throw raft::not_a_leader{_fsm->current_leader()};
    }

    co_await do_on_leader_with_retries(as, [&](const server_id& leader) -> future<do_on_leader_result> {
        auto reply = co_await [&]() -> future<add_entry_reply> {
            if (leader == _id) {
                // Make a copy since of the params since we may
                // still retry and forward them.
                co_return co_await execute_modify_config(leader, add, del, as);
            } else {
                logger.trace("[{}] forwarding the entry to {}", _tag, leader);
                try {
                    co_return co_await _rpc->send_modify_config(leader, add, del);
                } catch (const transport_error& e) {
                    logger.trace("[{}] send_modify_config on {} resulted in {}; "
                                 "rethrow as commit_status_unknown", _tag, leader, e);
                    throw raft::commit_status_unknown();
                }
            }
        }();
        if (std::holds_alternative<raft::entry_id>(reply)) {
            // Do not wait for the entry locally. The reply means that the leader committed it,
            // and there is no reason to wait for our local commit index to match.
            // See also #9981.
            co_return done{};
        }
        if (const auto e = std::get_if<raft::transient_error>(&reply)) {
            logger.trace("[{}] got {}", _tag, *e);
            co_return retry_with_leader{e->leader};
        }
        if (std::holds_alternative<not_a_member>(reply)) {
            co_await coroutine::return_exception(std::get<not_a_member>(reply));
        }
        throw std::get<raft::commit_status_unknown>(reply);
    });
}

void server_impl::append_entries(server_id from, append_request append_request) {
    _stats->append_entries_received++;
    _fsm->step(from, std::move(append_request));
}

void server_impl::append_entries_reply(server_id from, append_reply reply) {
    _stats->append_entries_reply_received++;
    _fsm->step(from, std::move(reply));
}

void server_impl::request_vote(server_id from, vote_request vote_request) {
    _stats->request_vote_received++;
    _fsm->step(from, std::move(vote_request));
}

void server_impl::request_vote_reply(server_id from, vote_reply vote_reply) {
    _stats->request_vote_reply_received++;
    _fsm->step(from, std::move(vote_reply));
}

void server_impl::timeout_now_request(server_id from, timeout_now timeout_now) {
    _stats->timeout_now_received++;
    _fsm->step(from, std::move(timeout_now));
}

void server_impl::read_quorum_request(server_id from, struct read_quorum read_quorum) {
    _stats->read_quorum_received++;
    _fsm->step(from, std::move(read_quorum));
}

void server_impl::read_quorum_reply(server_id from, struct read_quorum_reply read_quorum_reply) {
    _stats->read_quorum_reply_received++;
    _fsm->step(from, std::move(read_quorum_reply));
}

// Advances `run` to the term run of `ids` that covers `idx`, which must be
// within [ids.first_idx(), ids.last_idx]. Callers walk the waiters in index
// order, so the run only ever moves forward.
static term_t committed_term_for(const entry_id_range& ids, size_t& run, index_t idx) {
    while (run + 1 < ids.terms.size() && ids.terms[run + 1].first <= idx) {
        ++run;
    }
    return ids.terms[run].second;
}

void server_impl::notify_commit_waiters(const entry_id_range& ids) {
    SCYLLA_ASSERT(!ids.empty());
    size_t run = 0;
    while (!_awaited_commits.empty()) {
        index_t entry_idx = _awaited_commits.base_index();
        if (entry_idx > ids.last_idx) {
            break;
        }

        // if there is a waiter entry with an index smaller than first entry
        // it means that notification is out of order which is prohibited
        SCYLLA_ASSERT(entry_idx >= ids.first_idx());

        auto status = _awaited_commits.extract(entry_idx);
        if (status.term == committed_term_for(ids, run, entry_idx)) {
            status.done.set_value();
        } else {
            // The terms do not match which means that between the
            // times the entry was submitted and committed there
            // was a leadership change and the entry was replaced.
            status.done.set_exception(dropped_entry());
        }
        _stats->waiters_awoken++;
    }
    // Drop all waiters with smaller term that last one been committed
    // since there is no way they will be committed any longer (terms in
    // the log only grow).
    term_t last_committed_term = ids.terms.back().second;
    while (auto* status = _awaited_commits.peek_front()) {
        if (status->term < last_committed_term) {
            status->done.set_exception(dropped_entry());
            _awaited_commits.extract(_awaited_commits.base_index());
            _stats->waiters_awoken++;
        } else {
            break;
        }
    }
}

void server_impl::mark_committed(const entry_id_range& ids) {
    SCYLLA_ASSERT(!ids.empty());
    // Unlike the commit waiters, the apply waiters are not consumed from the
    // front here: the ones below this range are committed already and stay
    // until the applier fiber, which may lag arbitrarily far behind, gets to
    // their entries. So walk the range instead of the front of the queue.
    size_t run = 0;
    _awaited_applies.erase_if_in_range(ids.first_idx(), ids.last_idx,
            [&] (index_t entry_idx, op_status& status) {
        if (status.term == term_t{0}) {
            // Marked by wait_for_entry(), which checked the term against the
            // same entry: the fsm commits ahead of io_fiber reporting it.
            return true;
        }
        if (status.term == committed_term_for(ids, run, entry_idx)) {
            // Committed with the term the waiter expected. The applier fiber
            // resolves it once the entry is applied, without the entry.
            status.term = term_t{0};
            return true;
        }
        // The terms do not match, which means that between the times the
        // entry was submitted and committed there was a leadership change
        // and the entry was replaced. It will never be committed or
        // applied, so the waiter is dropped here, with the same status a
        // regular apply gives it, rather than left for the applier fiber
        // to reach an index it never will.
        status.done.set_exception(dropped_entry());
        _stats->waiters_awoken++;
        return false;
    });
    // Drop all waiters with a smaller term than the last one committed
    // since there is no way they will be committed any longer (terms in
    // the log only grow). Those are above the range, the ones below it are
    // committed and only waiting to be applied.
    term_t last_committed_term = ids.terms.back().second;
    // Stopping at the first waiter that is not stale is what this rule did
    // when it lived in notify_waiters(), and it keeps the walk proportional to
    // the waiters dropped rather than to those above the commit index. Waiter
    // terms are all but monotonic in index -- a waiter for a higher index was
    // submitted later, so with an equal or higher term -- the exception being
    // two waiters from different logs, where a newer leader's entry sits below
    // an older leader's. A stale waiter above the stopping point is then
    // missed, and the pass above drops it once its index is committed: a
    // delayed failure rather than a wrong one, as before.
    _awaited_applies.erase_leading_above(ids.last_idx + index_t{1}, [&] (index_t, op_status& status) {
        if (status.term == term_t{0}) {
            // Committed and marked by wait_for_entry(); io_fiber has yet to
            // report the batch that carries it.
            return true;
        }
        if (status.term >= last_committed_term) {
            return true;
        }
        status.done.set_exception(dropped_entry());
        _stats->waiters_awoken++;
        return false;
    });
}

void server_impl::mark_committed(const snapshot_descriptor& snp) {
    if (_awaited_applies.empty()) {
        return;
    }
    _awaited_applies.erase_if_in_range(_awaited_applies.base_index(), snp.idx,
            [&] (index_t, op_status& status) {
        if (status.term == snp.term) {
            status.term = term_t{0};
        }
        return true;
    });
}

void server_impl::drop_commit_waiters(const snapshot_descriptor* snp) {
    resolve_waiters(_awaited_commits, snp ? snp->idx : std::numeric_limits<index_t>::max(),
            [snp] (const op_status& status) {
        // The snapshot-term match proves the entry committed and is included
        // in the snapshot (Log Matching). A commit waiter at or below the
        // reported commit index was already notified by
        // notify_commit_waiters(), so without a snapshot nothing here is
        // known committed.
        return snp && status.term == snp->term;
    });
}

template <typename Committed>
void server_impl::resolve_waiters(waiter_queue& waiters, index_t upto, Committed committed) {
    while (!waiters.empty()) {
        index_t entry_idx = waiters.base_index();
        if (entry_idx > upto) {
            break;
        }
        auto status = waiters.extract(entry_idx);
        if (committed(status)) {
            status.done.set_value();
            _stats->waiters_awoken++;
        } else {
            status.done.set_exception(commit_status_unknown());
            _stats->waiters_dropped++;
        }
    }
}

void server_impl::signal_applied() {
    auto it = _awaited_indexes.begin();

    while (it != _awaited_indexes.end()) {
        if (it->first > _applied_idx) {
            break;
        }
        it->second.promise.set_value();
        it = _awaited_indexes.erase(it);
    }
}

void server_impl::signal_committed() {
    auto it = _awaited_commit_indexes.begin();

    while (it != _awaited_commit_indexes.end()) {
        if (it->first > _fsm->commit_idx()) {
            break;
        }
        it->second.promise.set_value();
        it = _awaited_commit_indexes.erase(it);
    }
}

template <typename Message>
void server_impl::send_message(server_id id, Message m) {
    std::visit([this, id] (auto&& m) {
        using T = std::decay_t<decltype(m)>;
        if constexpr (std::is_same_v<T, append_reply>) {
            _stats->append_entries_reply_sent++;
            _rpc->send_append_entries_reply(id, m);
        } else if constexpr (std::is_same_v<T, append_request>) {
            _stats->append_entries_sent++;
             _append_request_status[id].count++;
             _append_request_status[id].f = _append_request_status[id].f.then([this, cm = std::move(m), cid = id] () noexcept -> future<> {
                // We need to copy everything from the capture because it cannot be accessed after co-routine yields.
                server_impl* server = this;
                auto m = std::move(cm);
                auto id = cid;
                try {
                    co_await server->_rpc->send_append_entries(id, m);
                } catch(...) {
                    logger.debug("[{}] io_fiber failed to send a message to {}: {:t}", server->_tag, id, std::current_exception());
                }
                server->_append_request_status[id].count--;
                if (server->_append_request_status[id].count == 0) {
                   server->_append_request_status.erase(id);
                }
            });
        } else if constexpr (std::is_same_v<T, vote_request>) {
            _stats->vote_request_sent++;
            _rpc->send_vote_request(id, m);
        } else if constexpr (std::is_same_v<T, vote_reply>) {
            _stats->vote_request_reply_sent++;
            _rpc->send_vote_reply(id, m);
        } else if constexpr (std::is_same_v<T, timeout_now>) {
            _stats->timeout_now_sent++;
            _rpc->send_timeout_now(id, m);
        } else if constexpr (std::is_same_v<T, struct read_quorum>) {
            _stats->read_quorum_sent++;
            _rpc->send_read_quorum(id, std::move(m));
        } else if constexpr (std::is_same_v<T, struct read_quorum_reply>) {
            _stats->read_quorum_reply_sent++;
            _rpc->send_read_quorum_reply(id, std::move(m));
        } else if constexpr (std::is_same_v<T, install_snapshot>) {
            _stats->install_snapshot_sent++;
            // Send in the background.
            send_snapshot(id, std::move(m));
        } else if constexpr (std::is_same_v<T, snapshot_reply>) {
            _stats->snapshot_reply_sent++;
            SCYLLA_ASSERT(_snapshot_application_done.contains(id));
            // Send a reply to install_snapshot after
            // snapshot application is done.
            _snapshot_application_done[id].set_value(std::move(m));
            _snapshot_application_done.erase(id);
        } else {
            static_assert(false, "not all message types are handled");
        }
    }, std::move(m));
}

// Like `configuration_diff` but with `can_vote` information forgotten.
struct rpc_config_diff {
    server_address_set joining, leaving;
};

static rpc_config_diff diff_address_sets(const server_address_set& prev, const config_member_set& current) {
    rpc_config_diff result;
    for (const auto& s : current) {
        if (!prev.contains(s.addr)) {
            result.joining.insert(s.addr);
        }
    }
    for (const auto& s : prev) {
        if (!current.contains(s.id)) {
            result.leaving.insert(s);
        }
    }
    return result;
}

future<> server_impl::process_fsm_output(index_t& last_stable, fsm_output&& batch) {
    if (batch.term_and_vote) {
        // Current term and vote are always persisted
        // together. A vote may change independently of
        // term, but it's safe to update both in this
        // case.
        co_await _persistence->store_term_and_vote(batch.term_and_vote->first, batch.term_and_vote->second);
        _stats->store_term_and_vote++;

        // When the term advances, any in-flight snapshot transfers
        // belong to an outdated term: the progress tracker has been
        // reset in become_leader() or we are now a follower.
        // Abort them before we dispatch this batch's messages, which
        // may start fresh transfers for the new term.
        //
        // A vote may also change independently of the term (e.g. a
        // follower voting for a candidate at the same term), but in
        // that case there are no in-flight transfers and the abort
        // is a no-op.
        abort_snapshot_transfers();
    }

    if (batch.snp) {
        auto& [snp, is_local, preserve_log_entries] = *batch.snp;
        logger.trace("[{}] io_fiber storing snapshot {}", _tag, snp.id);
        // Persist the snapshot
        co_await _persistence->store_snapshot_descriptor(snp, preserve_log_entries);
        _snapshot_desc_idx = snp.idx;
        _snapshot_desc_idx_changed.broadcast();
        _stats->store_snapshot++;
        // If this is locally generated snapshot there is no need to
        // load it.
        if (!is_local) {
            // A snapshot received from the leader may advance the commit index
            // past entries this server never saw committed, so some commit
            // waiters may never get a committed batch covering them. Drop
            // them here, before the committed entries of this batch (which
            // start above the snapshot index) are notified below: this keeps
            // commit waiters dropped in index order, which
            // notify_commit_waiters() asserts.
            drop_commit_waiters(&snp);
            if (_non_joint_conf_commit_promise && !snp.config.is_joint() &&
                    snp.idx >= _non_joint_conf_commit_promise->conf_idx) {
                // A configuration change is in progress here, and the
                // snapshot says it has gone through. snp.config is the
                // configuration committed as of snp.idx, and the entry this
                // change appended -- joint, or simple when the voter set is
                // unchanged -- is at or below that, so its own fate was
                // decided by the drop above. Either it committed here, and
                // then a non-joint configuration committed at or above it is
                // the change's C_new: the simple entry itself, or the one the
                // fsm appends when a joint configuration commits; or it was
                // replaced, and set_configuration() is about to throw out of
                // its first wait and discard the value set here.
                //
                // And this is the only sign of it we will get. The C_new entry
                // is gone with the log this snapshot replaced, so no committed
                // batch will ever carry it (see fsm::get_output(), which
                // reports from above the snapshot index), and set_configuration()
                // would wait on its promise until the server was aborted.
                //
                // The index has to be compared: the promise is engaged before
                // the change's entry is known committed, so a snapshot that does
                // not reach it can arrive while the change is pending. The
                // configuration committed at such a snapshot is the one the
                // change is replacing, and says nothing about the change --
                // whose entry went with the log the snapshot replaced,
                // leaving its commit waiter to be failed once the index is
                // committed by whoever took over. It is `>=`: a single-entry
                // change's own entry is C_new, so a snapshot at it completes
                // the change; a snapshot at a joint entry is joint and is
                // excluded above.
                //
                // For how a single-entry change gets here, see
                // test_non_voter_conf_change_completed_by_a_snapshot_aux() in
                // test/raft/raft_server_test.cc.
                logger.trace("[{}] io_fiber: snapshot {} at idx {} carries a non-joint configuration,"
                        " completing the configuration change at idx {}",
                        _tag, snp.id, snp.idx, _non_joint_conf_commit_promise->conf_idx);
                std::exchange(_non_joint_conf_commit_promise, std::nullopt)->promise.set_value();
            }
            // Settle here, while the snapshot's term is at hand, which apply
            // waiters below the snapshot are for committed entries: those
            // io_fiber saw committed are marked already -- fsm::apply_snapshot()
            // takes a snapshot only once every committed entry has been
            // reported, and batches are processed in order -- and the
            // snapshot's term marks the rest that qualify. The applier fiber
            // resolves them all once it has loaded the snapshot, whether this
            // one or a newer one that replaced it in the mailbox.
            mark_committed(snp);
            // fsm::get_output() starts the committed range above the log's
            // snapshot index, so this batch reports nothing the snapshot
            // subsumes -- an assumption about the fsm that publish_committed()
            // depends on, hence checked here rather than trusted.
            SCYLLA_ASSERT(batch.committed.ids.empty() || batch.committed.ids.first_idx() > snp.idx);
            _applier_mailbox.publish_snapshot(std::move(snp));
        }
    }

    // The state machine must not be used once the server is aborted.
    // Dropping snapshots is just cleanup, so it's skipped rather than
    // stopping the fiber.
    if (!_aborted) {
        for (const auto& snp_id: batch.snps_to_drop) {
            _state_machine->drop_snapshot(snp_id);
        }
    }

    if (batch.log_entries.size()) {
        auto& entries = batch.log_entries;

        if (last_stable >= entries[0]->idx) {
            co_await _persistence->truncate_log(entries[0]->idx);
            _stats->truncate_persisted_log++;
        }

        utils::get_local_injector().inject("store_log_entries/test-failure",
            [] { throw std::runtime_error("store_log_entries/test-failure"); });

        // Combine saving and truncating into one call?
        // will require persistence to keep track of last idx
        co_await _persistence->store_log_entries(entries);

        last_stable = (*entries.crbegin())->idx;
        _stats->persisted_log_entries += entries.size();

        // Lets a test hold the io fiber on the batch that appends the non-joint
        // configuration entry, which the fsm produced together with the commit
        // of the joint one. Held here the entry is persisted but not yet sent
        // (the messages go out below), so it can never commit on this server,
        // and neither can any successor of it -- which is the only way to reach
        // the window where a snapshot is what carries the change through.
        // Meant for joint changes only; see set_configuration().
        if (_non_joint_conf_commit_promise && last_stable > _non_joint_conf_commit_promise->conf_idx) {
            co_await utils::get_local_injector().inject("block_raft_io_fiber_at_non_joint_conf",
                    utils::wait_for_message(std::chrono::minutes(5)));
        }
    }

    // Update RPC server address mappings. Add servers which are joining
    // the cluster according to the new configuration (obtained from the
    // last_conf_idx).
    //
    // It should be done prior to sending the messages since the RPC
    // module needs to know who should it send the messages to (actual
    // network addresses of the joining servers).
    rpc_config_diff rpc_diff;
    if (batch.configuration) {
        rpc_diff = diff_address_sets(get_rpc_config(), *batch.configuration);
        for (const auto& addr: rpc_diff.joining) {
            add_to_rpc_config(addr);
        }
        _rpc->on_configuration_change(rpc_diff.joining, {});
    }

     // After entries are persisted we can send messages.
    for (auto&& m : batch.messages) {
        try {
            send_message(m.first, std::move(m.second));
        } catch(...) {
            // Not being able to send a message is not a critical error
            logger.debug("[{}] io_fiber failed to send a message to {}: {:t}", _tag, m.first, std::current_exception());
        }
    }

    if (batch.configuration) {
        for (const auto& addr: rpc_diff.leaving) {
            abort_snapshot_transfer(addr.id);
            remove_from_rpc_config(addr);
        }
        _rpc->on_configuration_change({}, rpc_diff.leaving);
    }

    // Before the committed entries are persisted, and also when only a
    // snapshot moved the commit index.
    signal_committed();

    // Process committed entries.
    if (!batch.committed.ids.empty()) {
        auto& ids = batch.committed.ids;
        if (_non_joint_conf_commit_promise && batch.committed.non_joint_conf_committed) {
            std::exchange(_non_joint_conf_commit_promise, std::nullopt)->promise.set_value();
        }
        // Notify commit waiters here rather than in the applier fiber: an entry
        // is committed once a quorum of servers has it in their logs, regardless
        // of how far the local state machine got with applying entries, so the
        // notification must not depend on the applier fiber's progress (which
        // may lag behind, e.g. on a slow state machine).
        notify_commit_waiters(ids);
        // Settle what this commit means for the apply waiters while the
        // committed terms are at hand: the applier fiber may only get to the
        // entries much later, or never, if a snapshot replaces them first.
        mark_committed(ids);
        // Persisting the commit index is optional (see
        // persistence::store_commit_idx): a restarted server re-learns it from
        // the leader or, after a full cluster restart, the new leader recomputes
        // it from a quorum. So the commit notification above does not need to
        // wait for this write.
        //
        // Lets a test hold the io fiber before the commit index of entries
        // that start() did not wait for is persisted. On a running server
        // that is every commit, with the entries already in the persisted
        // log: a crash here leaves them past the persisted commit index. On
        // a restarted server it is every commit after start(); for a sole
        // voter, whose whole log start() applied, the first one is of the
        // dummy entry it appends as leader.
        if (ids.last_idx > _start_commit_idx) {
            co_await utils::get_local_injector().inject("block_raft_io_fiber_commit_past_start",
                    utils::wait_for_message(std::chrono::minutes(5)));
        }
        co_await _persistence->store_commit_idx(ids.last_idx);
        _stats->queue_entries_for_apply += ids.size();
        _applier_mailbox.publish_committed(ids.last_idx);
    }

    if (batch.max_read_id_with_quorum) {
        while (!_reads.empty() && _reads.front().id <= batch.max_read_id_with_quorum) {
            _reads.front().promise.set_value(_reads.front().idx);
            _reads.pop_front();
        }
    }
    if (!_fsm->is_leader()) {
        if (_stepdown_promise) {
            std::exchange(_stepdown_promise, std::nullopt)->set_value();
        }
        if (!_current_rpc_config.contains(_id)) {
            // The node is outside the configuration and not a leader, so it may
            // never learn the status of entries it submitted. Resolve all commit
            // waiters with commit_status_unknown. This runs after the waiters for
            // entries committed in this batch were notified above, so they are
            // not spuriously dropped.
            drop_commit_waiters();
            // - Tell the applier fiber to drop the apply waiters as well, once
            // it has applied everything committed so far -- so that waiters
            // that are about to be resolved normally are not spuriously
            // dropped.
            // - This may happen multiple times if `io_fiber` gets multiple batches when
            // we're outside the configuration, but it should eventually (and generally
            // quickly) stop happening (we're outside the config after all).
            _applier_mailbox.request_drop_apply_waiters();
        }
        // abort all read barriers
        for (auto& r : _reads) {
            r.promise.set_value(not_a_leader{_fsm->current_leader()});
        }
        _reads.clear();
    } else if (batch.abort_leadership_transfer) {
        if (_stepdown_promise) {
            std::exchange(_stepdown_promise, std::nullopt)->set_exception(timeout_error("Stepdown process timed out"));
        }
    }
    if (_leader_promise && _fsm->current_leader()) {
        std::exchange(_leader_promise, std::nullopt)->set_value();
    }
    if (_state_change_promise && batch.state_changed) {
        std::exchange(_state_change_promise, std::nullopt)->set_value();
    }
    if (_fsm->log_is_full()) {
        _applier_mailbox.notify_log_full();
    }
}

future<> server_impl::io_fiber(index_t last_stable) {
    logger.trace("[{}] io_fiber start", _tag);
    try {
        while (true) {
            co_await _events.when([this] { return _fsm->has_output(); });

            while (utils::get_local_injector().enter("poll_fsm_output/pause")) {
                co_await seastar::sleep(std::chrono::milliseconds(100));
            }

            _stats->polls++;

            auto batch = _fsm->get_output();
            co_await process_fsm_output(last_stable, std::move(batch));
        }
    } catch (seastar::broken_condition_variable&) {
        // Log fiber is stopped explicitly.
    } catch (...) {
        handle_background_error("io");
    }
    co_return;
}

void server_impl::send_snapshot(server_id dst, install_snapshot&& snp) {
    (void)seastar::with_gate(_snapshot_gate, [this, dst, snp = std::move(snp)] (this auto) -> future<> {
        // The transfer runs as a background coroutine tracked by _snapshot_gate.
        // The abort_source lives on the coroutine frame, and _snapshot_abort_sources
        // holds a raw pointer to it. abort_snapshot_transfer(s) can signal it
        // and erase the map entry synchronously.
        seastar::abort_source as;
        auto [_, inserted] = _snapshot_abort_sources.emplace(dst, &as);

        // Cross-term stale transfers are aborted in process_fsm_output
        // when term_and_vote changes (before messages are dispatched).
        // Within a term the FSM's progress tracker guarantees at most
        // one in-flight snapshot transfer per destination.
        SCYLLA_ASSERT(inserted);

        auto cleanup = seastar::defer([this, dst, &as] noexcept {
            // Only erase the map entry if it still points to our abort_source.
            // A new transfer for the same dst may have already replaced it.
            auto it = _snapshot_abort_sources.find(dst);
            if (it != _snapshot_abort_sources.end() && it->second == &as) {
                _snapshot_abort_sources.erase(it);
            }
        });

        auto f = co_await coroutine::as_future(futurize_invoke([&] {
            return _rpc->send_snapshot(dst, std::move(snp), as);
        }));

        if (as.abort_requested()) {
            f.ignore_ready_future();
            co_return;
        }

        auto reply = raft::snapshot_reply{.current_term = _fsm->get_current_term(), .success = false};
        if (f.failed()) {
            auto eptr = f.get_exception();
            const log_level lvl = try_catch<raft::destination_not_alive_error>(eptr) != nullptr
                    ? log_level::debug
                    : log_level::error;
            logger.log(lvl, "[{}] Transferring snapshot to {} failed with: {}", _tag, dst, eptr);
        } else {
            logger.trace("[{}] Transferred snapshot to {}", _tag, dst);
            reply = f.get();
        }
        _fsm->step(dst, std::move(reply));
    }).handle_exception([this, dst] (std::exception_ptr ep) {
        logger.error("[{}] Snapshot transfer to {} failed with: {}", _tag, dst, ep);
    });
}

future<snapshot_reply> server_impl::apply_snapshot(server_id from, install_snapshot snp) {
    snapshot_reply reply{_fsm->get_current_term(), false};
    // Previous snapshot processing may still be running if a connection from the leader was broken
    // after it sent install_snapshot but before it got a reply. It may case the snapshot to be resent
    // and it may arrive before the previous one is processed. In this rare case we return error and the leader
    // will try again later (or may be not if the snapshot that is been applied is recent enough)
    if (!_snapshot_application_done.contains(from)) {
        _fsm->step(from, std::move(snp));

        try {
            reply = co_await _snapshot_application_done[from].get_future();
        } catch (...) {
            logger.error("apply_snapshot[{}] failed with {:t}", _tag, std::current_exception());
        }
    }
    co_return reply;
}

future<> server_impl::applier_fiber() {
    logger.trace("applier_fiber start");

    // Loads the snapshot into the state machine and resolves the apply
    // waiters it covers.
    auto load_snapshot = [this] (snapshot_descriptor snp) -> future<> {
        SCYLLA_ASSERT(snp.idx >= _applied_idx);
        // Lets a test hold the applier fiber here, so that io_fiber
        // keeps processing fsm output (in particular, notifying commit
        // waiters) while a remote snapshot is still not applied.
        co_await utils::get_local_injector().inject("block_raft_applier_fiber_before_load_snapshot",
                utils::wait_for_message(std::chrono::minutes(5)));
        // Apply snapshot it to the state machine
        logger.trace("[{}] apply_fiber applying snapshot {}", _tag, snp.id);
        co_await usable_state_machine().load_snapshot(snp.id);
        // Resolve the apply waiters covered by the snapshot only now, after
        // load_snapshot(): a resolved "applied" waiter promises that the
        // local state machine already contains the entry's effect. The marked
        // ones are for committed entries, and a committed entry is included in
        // every later snapshot, so this one has just put their effects in
        // place; io_fiber marked everything below the snapshot that qualifies
        // when it received it (see mark_committed()), so the rest are of
        // unknown fate. The commit waiters were already dropped by io_fiber
        // when it received this snapshot, commitment does not depend on the
        // local apply progress.
        resolve_waiters(_awaited_applies, snp.idx, [] (const op_status& status) {
            return status.term == term_t{0};
        });
        _applied_idx = snp.idx;
        signal_applied();
        _stats->sm_load_snapshot++;
    };

    // Takes a state machine snapshot at the applied index and installs it
    // into the fsm, which drops the log up to it but for the trailing
    // entries.
    auto take_snapshot = [this] (size_t max_trailing, size_t max_trailing_bytes) -> future<> {
        // A snapshot already covers the applied index: one taken here on
        // a threshold at the same index, or one received from the leader
        // that got ahead of this fiber. The fsm would reject ours as
        // outdated, and a trigger_snapshot() waiter is satisfied by that
        // snapshot as well, once io_fiber stores it.
        if (_applied_idx <= _fsm->log_last_snapshot_idx()) {
            logger.trace("[{}] applier fiber: not taking a snapshot at idx={}, the snapshot at idx={} covers it",
                    _tag, _applied_idx, _fsm->log_last_snapshot_idx());
            co_return;
        }
        snapshot_descriptor snp;
        snp.idx = _applied_idx;
        // In the log: above the snapshot index, at most the applied index.
        snp.term = *_fsm->log_term_for(snp.idx);
        snp.config = _fsm->log_last_conf_for(snp.idx);
        logger.trace("[{}] applier fiber: taking snapshot term={}, idx={}", _tag, snp.term, snp.idx);
        snp.id = co_await usable_state_machine().take_snapshot();
        // Note that at this point (after the `co_await`), _fsm may already have applied a later snapshot.
        // That's fine, `_fsm->apply_snapshot` will simply ignore our current attempt; we will soon find
        // a later snapshot in the mailbox.
        if (!_fsm->apply_snapshot(snp, max_trailing, max_trailing_bytes, true)) {
            logger.trace("[{}] applier fiber: while taking snapshot term={} idx={} id={},"
                    " fsm received a later snapshot at idx={}", _tag, snp.term, snp.idx, snp.id, _fsm->log_last_snapshot_idx());
        }
        _stats->snapshots_taken++;
    };

    // True if the fsm refuses entries until its log shrinks, and a snapshot of
    // what has been applied shrinks it. The fsm refuses on the promise that we
    // take it (see fsm::can_shrink_log()), and the configured thresholds may
    // not call for it: the log may have filled up with uncommitted entries
    // after everything committed was applied, or an entry may not fit while
    // the log is below snapshot_threshold_log_size. If the leader needs this
    // server for a quorum, nothing else frees the room.
    auto room_due = [this] {
        return _fsm->log_is_full() && _applied_idx > _fsm->log_last_snapshot_idx();
    };

    // Applies the committed entries up to apply_upto, in bounded batches,
    // taking a state machine snapshot when the configured thresholds say so,
    // or when the fsm log is full.
    // Returns early, leaving _applied_idx below apply_upto, when a snapshot
    // received from the leader removed the remaining entries from the fsm log.
    auto apply_entries = [this, &take_snapshot, &room_due] (index_t apply_upto) -> future<> {
        while (_applied_idx < apply_upto) {
            // The backlog is unbounded, io_fiber never having been throttled
            // by the applier, and abort() doesn't wait for it to be applied.
            if (_aborted) {
                throw stop_apply_fiber{};
            }
            const index_t first_idx = _applied_idx + index_t{1};
            // A snapshot the fsm accepted while apply() was suspended dropped
            // the entries below it from the log. It lies at or above the end
            // of this round's range, so what is left to apply is either all
            // there or all gone; gone, the snapshot is on its way to the
            // mailbox, so leave and let the main loop start the next round
            // from it.
            //
            // The assert holds because apply_upto is the mailbox's index as
            // of the start of the round. A snapshot the fsm accepted after
            // the round began is above it: fsm::apply_snapshot() takes a
            // remote snapshot only above the local commit index, which the
            // mailbox's index stays at or below. One accepted before the
            // round began was either published by then -- the round was
            // handed it, loaded it, and _applied_idx sits at it, below
            // first_idx -- or unpublished, and then the mailbox's index is at
            // most the snapshot index, because io_fiber publishes the batch
            // carrying a snapshot before any batch whose committed entries
            // are above it (fsm::get_output() reports from above the log's
            // snapshot index, see the assert in process_fsm_output(), and
            // batches are processed in order).
            const index_t snapshot_idx = _fsm->log_last_snapshot_idx();
            SCYLLA_ASSERT(snapshot_idx < first_idx || snapshot_idx >= apply_upto);
            if (snapshot_idx >= first_idx) {
                co_return;
            }
            // Cap the batch: keeps the commands vector at most 100 KiB,
            // under the default 128 KiB seastar large allocation warning
            // threshold (see large_memory_allocation_warning_threshold).
            constexpr size_t max_apply_batch_entries = 100 * 1024 / sizeof(log_entry_ptr);
            const index_t last_idx = std::min(apply_upto, first_idx + index_t{max_apply_batch_entries - 1});

            // Only the shared pointers are copied, and they must be:
            // apply() below may suspend, and a snapshot received in
            // the meantime may truncate the log, so the batch has to
            // own its entries.
            log_entry_ptr_list commands;
            commands.reserve((last_idx - first_idx).value() + 1);
            for (auto idx = first_idx; idx <= last_idx; ++idx) {
                const log_entry_ptr& entry = _fsm->log_entry_at(idx);
                if (std::holds_alternative<command>(entry->data)) {
                    commands.push_back(entry);
                }
            }

            const auto size = commands.size();
            if (size) {
                try {
                    co_await usable_state_machine().apply(std::move(commands));
                } catch (abort_requested_exception& e) {
                    logger.debug("[{}] applier fiber stopped because state machine was aborted: {}", _tag, e);
                    throw stop_apply_fiber{};
                } catch (...) {
                    std::throw_with_nested(raft::state_machine_error{});
                }
                _stats->applied_entries += size;
            }

            // Use error injection to override the snapshot thresholds.
            // NOTE: we do not want to yield later since a snapshot could be applied in the meantime,
            // outdating the variables _applied_idx and last_snap_idx.
            co_await override_snapshot_thresholds();

            _applied_idx = last_idx;
            signal_applied();
            // Notify the waiters of the entries just applied. io_fiber reports
            // an entry committed before the applier fiber may apply it and
            // marks the waiter then (see mark_committed()), so every waiter
            // here is marked.
            resolve_waiters(_awaited_applies, last_idx, [] (const op_status& status) {
                SCYLLA_ASSERT(status.term == term_t{0});
                return true;
            });

            // It may happen that _fsm has already applied a later snapshot (from remote) that we didn't yet 'observe'
            // (i.e. didn't yet see in the mailbox) but will soon. We avoid unnecessary work
            // of taking snapshots ourselves but comparing our last index directly with what's currently in _fsm.
            const auto last_snap_idx = _fsm->log_last_snapshot_idx();

            const bool force_snapshot = utils::get_local_injector().enter("raft_server_force_snapshot");

            if (force_snapshot || (_applied_idx > last_snap_idx &&
                ((_applied_idx - last_snap_idx).value() >= _config.snapshot_threshold ||
                _fsm->log_memory_usage() >= _config.snapshot_threshold_log_size)) ||
                room_due())
            {
                const auto max_trailing = force_snapshot ? 0 : _config.snapshot_trailing;
                const auto max_trailing_bytes = force_snapshot ? 0 : _config.snapshot_trailing_size;
                co_await take_snapshot(max_trailing, max_trailing_bytes);
            }
        }
    };

    // True when there is something this fiber can act on right now. While a
    // snapshot the fsm has already accepted is still on its way from
    // io_fiber, the entries below it are gone from the log, so the fiber
    // waits for the snapshot rather than for more entries. The truncation
    // only ever moves up, so a stale read here cannot turn into a missed
    // wakeup; at worst it costs one extra turn through the loop.
    auto has_work = [this, &room_due] {
        const auto& mailbox = _applier_mailbox;
        if (mailbox.snapshot_to_load()) {
            return true;
        }
        if (_applied_idx < mailbox.stable_commit_idx()) {
            return _fsm->log_last_snapshot_idx() <= _applied_idx;
        }
        return mailbox.drop_apply_waiters_requested() || mailbox.snapshot_requested() || room_due();
    };

    try {
        while (true) {
            co_await _applier_mailbox.wait(has_work);

            auto input = _applier_mailbox.take();

            if (input.snapshot) {
                co_await load_snapshot(std::move(*input.snapshot));
            }

            co_await apply_entries(input.apply_upto);

            if (_applied_idx < _applier_mailbox.stable_commit_idx()) {
                // Either a snapshot the fsm accepted replaced the entries of
                // this round, and the next one starts from it once io_fiber
                // publishes it, or io_fiber published more entries while the
                // round was running. Apply those too before acting on the
                // requests below: the mailbox's index only grows, so this is
                // bounded by io_fiber running out of committed entries to
                // report, and it lets the apply waiters of those entries be
                // resolved successfully. The requests stay in the mailbox
                // meanwhile; they are acted on once everything committed
                // before them has been applied.
                continue;
            }

            if (_applier_mailbox.take_drop_apply_waiters_request()) {
                // The node is no longer part of a config and no longer the
                // leader, so it may never know the status of entries it
                // submitted. The commit waiters were already dropped by
                // io_fiber; settle the apply waiters here, now that
                // everything published by the time of the removal was applied
                // and its waiters were notified above. What is left is not
                // applied, a marked waiter's entry included: io_fiber marks a
                // waiter when it reports the commit, before publish_committed()
                // lets this fiber apply the entry, and only what is applied
                // may be reported applied.
                resolve_waiters(_awaited_applies, std::numeric_limits<index_t>::max(),
                        [] (const op_status&) { return false; });
            }

            if (_applier_mailbox.take_snapshot_request()) {
                co_await take_snapshot(0, 0);
            } else if (room_due()) {
                // apply_entries() takes this snapshot right after a batch, so
                // we get here when everything committed is applied and the log
                // became full after that: it filled up with entries which are
                // not committed yet, or an entry did not fit. The fsm refuses
                // entries on the promise that we take this snapshot (see
                // room_due()). If the leader needs this server for a quorum,
                // nothing gets committed or applied until the fsm has room, so
                // without this snapshot its log would stay full forever.
                co_await take_snapshot(_config.snapshot_trailing, _config.snapshot_trailing_size);
            }
        }
    } catch(stop_apply_fiber& ex) {
        // the fiber is aborted
    } catch (...) {
        handle_background_error("applier");
    }
    co_return;
}

term_t server_impl::get_current_term() const {
    return _fsm->get_current_term();
}

future<> server_impl::wait_for_apply(index_t idx, abort_source* as) {
    if (as && as->abort_requested()) {
        throw request_aborted(format(
                "Aborted before waiting for applying entry: {}, last committed entry: {}, last applied entry: {}",
                idx, _fsm->commit_idx(), _applied_idx));
    }

    check_not_aborted();

    if (idx > _applied_idx) {
        // The index is not applied yet. Wait for it.
        // This will be signalled when read_idx is applied
        auto it = _awaited_indexes.emplace(idx, awaited_index{{}, {}});
        if (as) {
            it->second.abort = as->subscribe([this, it] noexcept {
                it->second.promise.set_exception(
                    request_aborted(format(
                            "Aborted while waiting to apply entry: {}, last committed entry: {}, last applied entry: {}",
                            it->first, _fsm->commit_idx(), _applied_idx)));
                _awaited_indexes.erase(it);
            });
            SCYLLA_ASSERT(it->second.abort);
        }
        co_await it->second.promise.get_future();
    }
}

future<> server_impl::wait_for_commit(index_t idx, abort_source* as) {
    if (as && as->abort_requested()) {
        throw request_aborted(format(
                "Aborted before waiting for committing entry: {}, last committed entry: {}, last applied entry: {}",
                idx, _fsm->commit_idx(), _applied_idx));
    }

    check_not_aborted();

    if (idx > _fsm->commit_idx()) {
        auto it = _awaited_commit_indexes.emplace(idx, awaited_index{{}, {}});
        if (as) {
            it->second.abort = as->subscribe([this, it] noexcept {
                it->second.promise.set_exception(
                    request_aborted(format(
                            "Aborted while waiting to commit entry: {}, last committed entry: {}, last applied entry: {}",
                            it->first, _fsm->commit_idx(), _applied_idx)));
                _awaited_commit_indexes.erase(it);
            });
            SCYLLA_ASSERT(it->second.abort);
        }
        co_await it->second.promise.get_future();
    }
}

future<read_barrier_reply> server_impl::execute_read_barrier(server_id from, seastar::abort_source* as) {
    check_not_aborted();

    logger.trace("[{}] execute_read_barrier start", _tag);

    std::optional<std::pair<read_id, index_t>> rid;
    try {
        rid = _fsm->start_read_barrier(from);
        if (!rid) {
            // cannot start a barrier yet
            return make_ready_future<read_barrier_reply>(std::monostate{});
        }
    } catch (not_a_leader& err) {
        return make_ready_future<read_barrier_reply>(err);
    }
    logger.trace("[{}] execute_read_barrier read id is {} for commit idx {}",
        _tag, rid->first, rid->second);
    if (as && as->abort_requested()) {
        return make_exception_future<read_barrier_reply>(
            request_aborted(format("Abort requested before waiting for read barrier from {}, read id is {} for commit idx {}", from, rid->first, rid->second)));
    }
    _reads.push_back({rid->first, rid->second, {}, {}});
    auto read = std::prev(_reads.end());
    if (as) {
        read->abort = as->subscribe([this, read, from] noexcept {
            read->promise.set_exception(
                request_aborted(format("Abort requested while waiting for read barrier from {}, read id is {} for commit idx {}", from, read->id, read->idx)));
            _reads.erase(read);
        });
        SCYLLA_ASSERT(read->abort);
    }
    return read->promise.get_future();
}

future<read_barrier_reply> server_impl::get_read_idx(server_id leader, seastar::abort_source* as) {
    if (_id == leader) {
        return execute_read_barrier(_id, as);
    } else {
        return _rpc->execute_read_barrier_on_leader(leader);
    }
}

future<index_t> server_impl::get_read_barrier_idx(seastar::abort_source* as, bool commit_only) {
    index_t read_idx;

    co_await do_on_leader_with_retries(as, [&](const server_id& leader) -> future<do_on_leader_result> {
        auto applied = _applied_idx;
        auto committed = _fsm->commit_idx();
        read_barrier_reply res;
        try {
            res = co_await get_read_idx(leader, as);
        } catch (const transport_error& e) {
            logger.trace("[{}] read_barrier on {} resulted in {}; retrying", _tag, leader, e);
            co_return retry_with_leader{server_id{}};
        }
        if (std::holds_alternative<std::monostate>(res)) {
            // the leader is not ready to answer because it did not
            // committed any entries yet, so wait for any entry to be
            // committed (if non were since start of the attempt) and retry.
            logger.trace("[{}] read_barrier leader not ready", _tag);
            if (commit_only) {
                co_await wait_for_commit(++committed, as);
            } else {
                co_await wait_for_apply(++applied, as);
            }
            co_return retry_now{};
        }
        if (std::holds_alternative<raft::not_a_leader>(res)) {
            co_return retry_with_leader{std::get<not_a_leader>(res).leader};
        }
        read_idx = std::get<index_t>(res);
        co_return done{};
    });
    co_return read_idx;
}

future<> server_impl::read_barrier(seastar::abort_source* as) {
    logger.trace("[{}] read_barrier start", _tag);
    const auto read_idx = co_await get_read_barrier_idx(as, false);
    logger.trace("[{}] read_barrier read index {}, applied index {}", _tag, read_idx, _applied_idx);
    co_return co_await wait_for_apply(read_idx, as);
}

future<> server_impl::commit_barrier(seastar::abort_source* as) {
    logger.trace("[{}] commit_barrier start", _tag);
    const auto read_idx = co_await get_read_barrier_idx(as, true);
    logger.trace("[{}] commit_barrier read index {}, commit index {}", _tag, read_idx, _fsm->commit_idx());
    co_return co_await wait_for_commit(read_idx, as);
}

void server_impl::abort_snapshot_transfer(server_id id) {
    auto it = _snapshot_abort_sources.find(id);
    if (it != _snapshot_abort_sources.end()) {
        logger.trace("[{}] Request abort of snapshot transfer to {}", _tag, id);
        it->second->request_abort();
        _snapshot_abort_sources.erase(it);
    }
}

void server_impl::abort_snapshot_transfers() {
    for (auto&& [id, as] : _snapshot_abort_sources) {
        logger.trace("[{}] Request abort of snapshot transfer to {}", _tag, id);
        as->request_abort();
    }
    _snapshot_abort_sources.clear();
}

void server_impl::check_not_aborted() {
    if (_aborted) {
        throw stopped_error(*_aborted);
    }
}

state_machine& server_impl::usable_state_machine() {
    // abort() sets _aborted before it aborts the state machine.
    if (_aborted) {
        throw abort_requested_exception{};
    }
    return *_state_machine;
}

void server_impl::handle_background_error(const char* fiber_name) {
    _is_alive = false;
    auto e = std::current_exception();
    // abort() aborts the state machine while the fibers still run, so a call
    // in progress may fail because of that, with abort_requested_exception
    // (see state_machine::abort()). The applier fiber also fails with it if
    // it reaches the state machine afterwards (see usable_state_machine()).
    // The services the fibers use may also be stopping already, e.g. on node
    // shutdown, and fail them with gate_closed_exception (SCYLLADB-2632). Any
    // other error is reported: it isn't explained by the abort.
    if (_aborted && (try_catch_nested<seastar::abort_requested_exception>(e)
            || try_catch_nested<seastar::gate_closed_exception>(e))) {
        logger.debug("[{}] {} fiber stopped while aborting raft server: {:t}", _tag, fiber_name, e);
        return;
    }
    logger.error("[{}] {} fiber stopped because of the error: {}", _tag, fiber_name, e);
    if (_config.on_background_error) {
        _config.on_background_error(e);
    }
}

future<> server_impl::abort(sstring reason) {
    // Every step below has to run even if an earlier one failed: the server is
    // destroyed as soon as abort() resolves, so whatever is left running would
    // use freed memory. Report the first error once everything is stopped.
    std::exception_ptr first_error;
    const auto note_error = [this, &first_error] (std::exception_ptr e, const std::string_view step) {
        logger.error("[{}] abort: {} failed: {:t}", _tag, step, e);
        if (!first_error) {
            first_error = std::move(e);
        }
    };
    const auto maybe_note_error = [&note_error] (future<> f, const std::string_view step) -> future<> {
        auto result = co_await coroutine::as_future(std::move(f));
        if (result.failed()) {
            note_error(std::move(result).get_exception(), step);
        }
    };

    _is_alive = false;
    _aborted = std::move(reason);
    logger.trace("[{}]: abort() called", _tag);

    // Break _events before stopping the fsm. Stopping it changes the role,
    // which signals _events. An idle io fiber would then wake up and run
    // one more, redundant pass during abort().
    _events.broken();

    try {
        _fsm->stop();
    } catch (...) {
        note_error(std::current_exception(), "stopping fsm");
    }

    _snapshot_desc_idx_changed.broken();
    // Fail the callers waiting for admission like every other waiter below.
    _add_entry_admission.broken(stopped_error(*_aborted));

    // IO and applier fibers may update waiters and start new snapshot
    // transfers, so abort them first. Aborting the state machine here
    // to interrupt ongoing apply/snapshot operations.
    _applier_mailbox.stop();

    // Only the state machine is aborted before waiting for the fibers. RPC
    // and persistence are aborted only after that, so the fibers' calls to
    // them are waited for rather than interrupted. Aborting them early too
    // needs a closer look at how they and the fibers handle that.
    auto abort_sm = futurize_invoke(&state_machine::abort, *_state_machine);
    co_await maybe_note_error(
        seastar::when_all_succeed(
            std::move(_io_status),
            std::move(_applier_status)).discard_result(),
        "waiting for the io and applier fibers");

    // Start RPC abort before aborting snapshot applications or destroying entry waiters.
    // After calling `_rpc->abort()` no new snapshot applications should be started or new waiters created
    // (see `rpc::abort()` comment and `_aborted` flag).
    auto abort_rpc = futurize_invoke(&rpc::abort, *_rpc);
    auto abort_persistence = futurize_invoke(&persistence::abort, *_persistence);

    // Abort snapshot applications before waiting for `abort_rpc`,
    // since the RPC implementation may wait for snapshot applications to finish.
    for (auto&& [_, f] : _snapshot_application_done) {
        f.set_exception(std::runtime_error("Snapshot application aborted"));
    }

    // Destroy entry waiters before waiting for `abort_rpc`,
    // since the RPC implementation may wait for forwarded `modify_config` calls to finish
    // (and `modify_config` does not finish until the configuration entry is committed or an error occurs).
    _awaited_commits.for_each([&](index_t, op_status& status) {
        status.done.set_exception(stopped_error(*_aborted));
    });
    _awaited_applies.for_each([&](index_t, op_status& status) {
        status.done.set_exception(stopped_error(*_aborted));
    });
    _awaited_commits.clear();
    _awaited_applies.clear();
    if (_non_joint_conf_commit_promise) {
        std::exchange(_non_joint_conf_commit_promise, std::nullopt)->promise.set_exception(stopped_error(*_aborted));
    }

    // Complete all read attempts with not_a_leader
    for (auto& r: _reads) {
        r.promise.set_value(raft::not_a_leader{server_id{}});
    }
    _reads.clear();

    // Abort all read_barriers with an exception
    for (auto& i : _awaited_indexes) {
        i.second.promise.set_exception(stopped_error(*_aborted));
    }
    _awaited_indexes.clear();
    for (auto& i : _awaited_commit_indexes) {
        i.second.promise.set_exception(stopped_error(*_aborted));
    }
    _awaited_commit_indexes.clear();

    co_await maybe_note_error(
        seastar::when_all_succeed(
            std::move(abort_rpc),
            std::move(abort_sm),
            std::move(abort_persistence)).discard_result(),
        "aborting the rpc, the state machine, and the persistence");

    if (_leader_promise) {
        _leader_promise->set_exception(stopped_error(*_aborted));
    }
    if (_tick_promise) {
        _tick_promise->set_exception(stopped_error(*_aborted));
    }

    if (_state_change_promise) {
        _state_change_promise->set_exception(stopped_error(*_aborted));
    }

    if (_stepdown_promise) {
        _stepdown_promise->set_exception(stopped_error(*_aborted));
    }

    abort_snapshot_transfers();

    auto append_futures = _append_request_status | boost::adaptors::map_values |  boost::adaptors::transformed([] (append_request_queue& a) -> future<>& { return a.f; });

    std::array<future<>, 2> gates{_snapshot_gate.close(), _do_on_leader_gate.close()};

    auto all_futures = std::views::concat(append_futures, gates);

    co_await maybe_note_error(
        seastar::when_all_succeed(
            all_futures.begin(), all_futures.end()).discard_result(),
        "waiting for in-flight requests");

    if (first_error) {
        co_await coroutine::return_exception_ptr(std::move(first_error));
    }
}

bool server_impl::is_alive() const {
    return _is_alive;
}

future<> server_impl::set_configuration(config_member_set c_new, seastar::abort_source* as) {
    check_not_aborted();
    const auto& cfg = _fsm->get_configuration();
    // 4.1 Cluster membership changes. Safety.
    // When the leader receives a request to add or remove a server
    // from its current configuration (C old ), it appends the new
    // configuration (C new ) as an entry in its log and replicates
    // that entry using the normal Raft mechanism.
    auto [joining, leaving] = cfg.diff(c_new);
    if (joining.size() == 0 && leaving.size() == 0) {
        co_return;
    }

    _stats->add_config++;

    if (_non_joint_conf_commit_promise) {
        logger.warn("[{}] set_configuration: a configuration change is still in progress (at index: {}, config: {})",
            _tag, _fsm->log_last_conf_idx(), cfg);
        throw conf_change_in_progress{};
    }

    const auto& e = _fsm->add_entry(raft::configuration{std::move(c_new)});

    // We've just submitted a configuration to be committed: joint or,
    // when the voter set is unchanged, simple (see fsm::add_entry()).
    // Once the FSM discovers a committed joint configuration,
    // it appends a corresponding non-joint entry; a simple one is
    // that non-joint entry itself.
    // By waiting for the submitted entry first we ensure
    // that the next non-joint configuration we get from fsm in io_fiber
    // would be the one corresponding to our change,
    // no matter if the leader changed in the meantime.

    auto f = _non_joint_conf_commit_promise.emplace(awaited_conf_change{.conf_idx = e.idx}).promise.get_future();
    if (as) {
        _non_joint_conf_commit_promise->abort = as->subscribe([this, idx = e.idx, term = e.term] noexcept {
            // If we're inside this callback, the subscription wasn't destroyed yet.
            // The subscription is destroyed when the field is reset, so if we're here, the field must be engaged.
            SCYLLA_ASSERT(_non_joint_conf_commit_promise);
            // Whoever resolves the promise must reset the field. Thus, if we're here, the promise is not resolved.
            std::exchange(_non_joint_conf_commit_promise, std::nullopt)
                ->promise.set_exception(request_aborted(
                    format("Aborted while setting configuration (at index: {}, term: {}, current config: {})", idx, term, _fsm->get_configuration())));
        });
    }

    try {
        co_await wait_for_entry({.term = e.term, .idx = e.idx}, wait_type::committed, as);
    } catch (...) {
        _non_joint_conf_commit_promise.reset();
        // We need to 'observe' possible exceptions in f, otherwise they will be
        // considered unhandled and cause a warning.
        (void)f.handle_exception([tag = _tag] (auto e) {
            logger.trace("[{}] error while waiting for non-joint configuration to be committed: {}", tag, e);
        });
        throw;
    }

    // Lets a test hold the caller here: the joint configuration is committed
    // and the non-joint one is still pending, which is the window in which a
    // snapshot can be the only thing that carries the change through (see
    // process_fsm_output()). The hook is meant for joint changes: a
    // single-entry change's own entry is C_new, so it is complete once that
    // entry is committed, yet it reaches this point too, so a test of a
    // single-entry change must not enable the hook.
    co_await utils::get_local_injector().inject("block_raft_set_configuration_before_non_joint",
            utils::wait_for_message(std::chrono::minutes(5)));

    co_await std::move(f);
}

raft::configuration
server_impl::get_configuration() const {
    return _fsm->get_configuration();
}

bool server_impl::is_configuration_committed() const {
    return _fsm->log_last_conf_idx() <= _fsm->commit_idx();
}

server_status server_impl::get_status() const {
    auto status = _fsm->get_status();
    status.applied_idx = _applied_idx;
    // The entries waiting for their turn to be appended wait for the log
    // memory too, for as long as the entry ahead of them does.
    if (status.log_limiter_waiters) {
        status.log_limiter_waiters += _add_entry_admission.waiters();
    }
    return status;
}

void server_impl::wait_until_candidate() {
    while (_fsm->is_follower()) {
        _fsm->tick();
    }
}

// Wait until candidate is either leader or reverts to follower
future<> server_impl::wait_election_done() {
    while (_fsm->is_candidate()) {
        co_await yield();
    };
}

future<> server_impl::wait_log_idx_term(std::pair<index_t, term_t> idx_log) {
    while (_fsm->log_last_term() < idx_log.second || _fsm->log_last_idx() < idx_log.first) {
        co_await seastar::sleep(5us);
    }
}

std::pair<index_t, term_t> server_impl::log_last_idx_term() {
    return {_fsm->log_last_idx(), _fsm->log_last_term()};
}

bool server_impl::is_leader() {
    return _fsm->is_leader();
}

raft::server_id server_impl::current_leader() const {
    return _fsm->current_leader();
}

void server_impl::set_priority_members(std::vector<server_id> members) {
    _fsm->set_priority_members(std::move(members));
}

void server_impl::decline_leadership() {
    _fsm->decline_leadership();
}

void server_impl::elapse_election() {
    while (_fsm->election_elapsed() < ELECTION_TIMEOUT) {
        _fsm->tick();
    }
}

void server_impl::tick() {
    _fsm->tick();

    if (_tick_promise && !_aborted) {
        std::exchange(_tick_promise, std::nullopt)->set_value();
    }
}

raft::server_id server_impl::id() const {
    return _id;
}

const server_address_set& server_impl::get_rpc_config() const {
    return _current_rpc_config;
}

void server_impl::add_to_rpc_config(server_address srv) {
    _current_rpc_config.emplace(std::move(srv));
}

void server_impl::remove_from_rpc_config(const server_address& srv) {
    _current_rpc_config.erase(srv);
}

future<> server_impl::stepdown(logical_clock::duration timeout, server_id target) {
    if (_stepdown_promise) {
        return make_exception_future<>(std::logic_error("Stepdown is already in progress"));
    }
    try {
        _fsm->transfer_leadership(timeout, target);
    } catch (...) {
        return make_exception_future<>(std::current_exception());
    }
    _stepdown_promise = promise<>();
    return _stepdown_promise->get_future();
}

size_t server_impl::max_command_size() const {
    return _config.max_command_size;
}

std::unique_ptr<server> create_server(server_id uuid, std::unique_ptr<rpc> rpc,
    std::unique_ptr<state_machine> state_machine, std::unique_ptr<persistence> persistence,
    seastar::shared_ptr<failure_detector> failure_detector, server::configuration config,
    lw_shared_ptr<server_stats> stats) {
    SCYLLA_ASSERT(uuid != raft::server_id{utils::UUID(0, 0)});
    return std::make_unique<raft::server_impl>(uuid, std::move(rpc), std::move(state_machine),
        std::move(persistence), failure_detector, config, std::move(stats));
}

std::ostream& operator<<(std::ostream& os, const server_impl& s) {
    fmt::print(os, "[id: {}, fsm ({})]\n", s._id, *s._fsm);
    return os;
}

future<> server_impl::override_snapshot_thresholds() {
    return utils::get_local_injector().inject("raft_server_set_snapshot_thresholds", [this](auto& handler) -> future<> {
        const auto set_parameter = [&handler](auto& target, const std::string_view name) -> void {
            const auto from = handler.get(name);
            if (from) {
                try {
                    target = boost::lexical_cast<std::remove_reference_t<decltype(target)>>(*from);
                    logger.info("Applied _config.{}={}", name, *from);
                } catch (const boost::bad_lexical_cast& e) {
                    on_internal_error(
                        logger, fmt::format("Could not apply a snapshot threshold param: {}, value: {}, error: {}",
                                            name, *from, e.what()));
                }
            }
        };

        set_parameter(_config.snapshot_threshold, "snapshot_threshold");
        set_parameter(_config.snapshot_threshold_log_size, "snapshot_threshold_log_size");
        set_parameter(_config.snapshot_trailing, "snapshot_trailing");
        set_parameter(_config.snapshot_trailing_size, "snapshot_trailing_size");
        return make_ready_future<>();
    });
}
} // end of namespace raft
