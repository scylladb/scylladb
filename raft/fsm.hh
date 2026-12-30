/*
 * Copyright (C) 2020-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#pragma once

#include <ranges>

#include <seastar/core/condition-variable.hh>
#include <seastar/core/on_internal_error.hh>
#include "utils/assert.hh"
#include "utils/chunked_vector.hh"
#include "utils/small_vector.hh"
#include "raft.hh"
#include "tracker.hh"
#include "log.hh"

namespace raft {

// The ids (index and term) of a contiguous run of log entries,
// [first_idx(), last_idx]. The terms are stored run-length encoded: one
// (first index, term) pair per stretch of equal terms, in index order.
// Nearly always a single pair.
struct entry_id_range {
    index_t last_idx = index_t{0};
    utils::small_vector<std::pair<index_t, term_t>, 1> terms;

    bool empty() const {
        return terms.empty();
    }
    index_t first_idx() const {
        return terms.front().first;
    }
    size_t size() const {
        return empty() ? 0 : (last_idx - first_idx()).value() + 1;
    }
    // Appends the id of the entry right after last_idx (or of the first
    // entry, when empty).
    void append(index_t idx, term_t term) {
        SCYLLA_ASSERT(empty() || idx == last_idx + index_t{1});
        if (terms.empty() || terms.back().second != term) {
            terms.emplace_back(idx, term);
        }
        last_idx = idx;
    }
};

// The entries that became committed with one fsm output.
struct committed_batch {
    entry_id_range ids;
    // A non-joint configuration entry is among them.
    bool non_joint_conf_committed = false;
};

// State of the FSM that needs logging & sending.
struct fsm_output {
    struct applied_snapshot {
        snapshot_descriptor snp;
        bool is_local;

        // Always 0 for non-local snapshots.
        size_t preserved_log_entries;
    };
    std::optional<std::pair<term_t, server_id>> term_and_vote;
    log_entry_ptr_list log_entries;
    // Engaged if log_entries replace entries of an earlier output, which
    // truncates the persisted log: the end of the log right before the first
    // of log_entries. Taken together with the entries, since the log can be
    // cut again, below them, before they are persisted.
    std::optional<log_truncation> truncation;
    utils::chunked_vector<std::pair<server_id, rpc_message>> messages;
    // Empty when the commit index did not advance. Only the entry ids are
    // reported: the entries themselves stay in the log, the consumer reads
    // them from there while the log still holds them, and the terms let it
    // resolve the waiters even after a snapshot has replaced the entries.
    committed_batch committed;
    std::optional<applied_snapshot> snp;
    // In a typical scenario contains only one item, occasionally more.
    utils::small_vector<snapshot_id, 1> snps_to_drop;
    // Latest configuration obtained from the log in case it has changed
    // since last fsm output poll.
    std::optional<config_member_set> configuration;
    std::optional<read_id> max_read_id_with_quorum;
    // True if there was a state change.
    // Events can be coalesced, so this cannot be used to get
    // all state changes, only to know that the state changed
    // at least once
    bool state_changed = false;
    // Set to true if a leadership transfer was aborted since the last output
    bool abort_leadership_transfer;
};

struct fsm_config {
    // max size of appended entries in bytes
    size_t append_request_threshold;
    // Limit in bytes on the size of in-memory part of the log after
    // which requests are stopped to be admitted until the log
    // is shrunk back by a snapshot. Should be greater than
    // the sum of sizes of trailing log entries, otherwise the state
    // machine will deadlock.
    size_t max_log_size;
    // Limit in bytes on the size of the in-memory part of the log while this
    // server is not a leader. A follower appends only the prefix of an
    // append_request which fits into this limit and reports back the index it
    // actually reached, which makes the leader stop replicating to it until a
    // snapshot shrinks the log again.
    //
    // At least max_log_size + snapshot_trailing_size, which is what a follower
    // legitimately holds: the leader's entire log, plus its own trailing
    // entries, which the leader may already have dropped.
    //
    // The escape hatch in append_entries() - while can_shrink_log() is false
    // we let one entry through per request - keeps this bound, because while
    // it is open the leader's log bounds ours. We cannot shrink while nothing
    // above our snapshot index is committed, and append_entries() reads a
    // request's commit index before it decides, so the leader has committed
    // nothing above our snapshot index either. Its snapshot index is then at
    // or below ours, so its log holds every entry above our snapshot index it
    // can send us, and our log is a subset of it.
    //
    // A leader's log is at most this large: it admits up to max_log_size, and
    // become_leader() charges the log it already holds to
    // log_limiter_semaphore, so a leader elected with a full follower's log
    // admits nothing more until that log shrinks.
    //
    // The hatch closes on the first request whose commit index passes our
    // snapshot index.
    //
    // Members configured with different max_log_size are supported, and bound
    // a follower by the leader's log: a leader configured larger pushes a
    // smaller follower past this value, and the follower throttles it from
    // there, so replication runs at the pace of the smallest limit in the
    // group.
    //
    // Zero means unlimited.
    size_t max_follower_log_size;
    // If set to true will enable prevoting stage during election
    bool enable_prevoting;
    // Enables fast bootstrap and selects which voting member becomes the initial
    // leader on a fresh multi-node group (empty log). When set, that member
    // starts an election immediately on construction instead of waiting for the
    // randomized election timeout, which speeds up the initial leader election.
    // The chosen member is the one at rank (*fast_bootstrap_seed % num_voters) in
    // ascending server_id order. Callers that manage many groups (e.g. one per
    // tablet) can derive the seed from the group id so that leadership is spread
    // across nodes instead of always landing on the smallest-id one; a seed of 0
    // selects the smallest-id voter, and the preferred leader, if there is one,
    // takes precedence over the seed. When unset (the default), fast bootstrap is disabled and
    // a bare fsm starts as a follower; raft::server sets it.
    std::optional<uint64_t> fast_bootstrap_seed;
    // LeaseGuard leader-lease parameters. When present and enabled, the leader
    // records `clock.interval_now()` in each log entry it creates, defers
    // committing writes until a deposed leader's lease has expired, and may
    // serve linearizable reads locally while its own lease is valid.
    struct leaseguard_config {
        // Source of bounded-uncertainty time readings. Non-owning: must outlive
        // the fsm.
        bounded_clock& clock;
        // Lease duration (Δ). Should be on the order of the election timeout.
        // (arXiv:2512.15659 "Raft Leases Done  Right", Section 5.2)
        lease_clock::duration delta;
        // When false, the fsm stamps no entries, serves no lease reads, renews
        // nothing and does not step down on clock loss. As a leader it still
        // defers committing while a deposed leader's lease may be live: when an
        // entry at or above its commit index carries a lease time, or the entry
        // at its commit index is folded into a snapshot, it waits delta +
        // delta/8 of `clock.monotonic_now()` since its election. So leases can
        // be enabled or disabled one server at a time.
        bool enabled = true;
    };
    std::optional<leaseguard_config> leaseguard;
    // Servers to prefer as leader, best first. The first one which can vote and is
    // alive gets the earliest election timeout slot - unless its own clock is unusable
    // while leases are on - and everybody else randomizes after it. A bias, not a
    // guarantee. A leader hands the leadership over to a server ahead of it on the
    // list once that one keeps up with its log. Read whenever the election timer is
    // armed or the leader ticks, and replaced by fsm::set_priority_members(). Empty =>
    // ordinary Raft.
    std::vector<server_id> priority_members;
};

class fsm;

// 3.3 Raft Basics
// At any given time each server is in one of three states:
// leader, follower, or candidate.
// In normal operation there is exactly one leader and all of the
// other servers are followers. Followers are passive: they issue
// no requests on their own but simply respond to requests from
// leaders and candidates. The leader handles all client requests
// (if a client contacts a follower, the follower redirects it to
// the leader). The third state, candidate, is used to elect a new
// leader.
struct follower {
    server_id current_leader;
};
struct candidate {
     // Votes received during an election round.
    raft::votes votes;
    // True if the candidate in prevote state
    bool is_prevote;
    candidate(configuration configuration, bool prevote) :
               votes(std::move(configuration)), is_prevote(prevote) {}
};
struct leader {
    // A state for each follower
    raft::tracker tracker;
    // Used to access new leader to set semaphore exception
    const raft::fsm& fsm;
    // Used to limit log size
    lw_shared_ptr<seastar::semaphore> log_limiter_semaphore;
    // If the leader is in the process of transferring the leadership
    // contains a time point in the future the transfer will be aborted at
    // unless completes successfully till then.
    std::optional<logical_clock::time_point> stepdown;
    // No automatic transfer is started before this; see maybe_transfer_leadership().
    logical_clock::time_point transfer_retry_not_before;
    // _log.last_idx() as of the previous tick; see handover_target().
    index_t last_idx_at_prev_tick;
    // If timeout_now was already sent to one of the followers contains the id of the follower
    // it was sent to
    std::optional<server_id> timeout_now_sent;
    // If set, leadership transfer must select this voting follower once it has
    // caught up with the leader's log.
    std::optional<server_id> leadership_transfer_target;
    // A source of read ids - a monotonically growing (in single term) identifiers of
    // reads issued by the state machine. Using monotonic ids allows the leader to
    // resolve all preceding read requests when a quorum of acks from followers arrive
    // to any newer request without tracking each request individually.
    read_id last_read_id{0};
    // Set to true when last_read_id increases and reset back in get_output() call
    bool last_read_id_changed = false;
    read_id max_read_id_with_quorum{0};

    // LeaseGuard: a linearizable read was served in this leadership term since
    // the last lease-renewal no-op. Gates proactive lease extension in
    // tick_leader() so that a read-only workload keeps the lease alive, while an
    // idle group (no reads) appends nothing.
    bool read_since_renewal = false;

    // LeaseGuard: index of the newest log entry that predates this leader's
    // term (i.e. the deposed leader's lease), captured at election time as
    // last_idx(). Non-zero whenever the group has any prior entry -- including
    // when the in-memory log is empty but a snapshot covers earlier entries, in
    // which case it equals the snapshot index. Zero only for a genesis cluster
    // with no entries at all (in memory or snapshot), where there is no deposed
    // lease to wait for.
    index_t last_prev_term_idx{0};
    // LeaseGuard: a bounded-uncertainty time reading taken at or shortly after
    // this node became leader. Every prior-term entry was created before the
    // election, so once this reading is more than delta old the deposed lease is
    // guaranteed expired. Used as the age reference when the deposed leader's
    // entry is not available in memory (folded into a snapshot, empty log at
    // election, or no recorded interval of its own). Set lazily on the first
    // available clock reading, so it may be empty until then.
    std::optional<time_bounds> lease_wait_start;
    // LeaseGuard: elapsed-time reading taken when this node became leader. Every
    // prior-term entry was created before the election, so once delta of physical
    // time has passed since this anchor the deposed lease is certainly expired.
    // Unlike lease_wait_start this needs no synchronized clock, so it is the path
    // that lets a leader with an unusable clock make progress at all rather than
    // stalling. See prev_term_lease_expired().
    mono_clock::time_point lease_wait_mono_start{};
    // LeaseGuard: set once the deferred-commit restriction no longer applies
    // for this leadership term -- either because there was no deposed lease to
    // wait for (no prior-term entry at election) or because that lease has
    // expired.
    bool lease_wait_done = false;
    // LeaseGuard: when a commit was last deferred, empty before the first one.
    // server_stats::lease_wait_time already holds the wait up to this time.
    std::optional<mono_clock::time_point> lease_wait_counted_until;
    // LeaseGuard: true once we have warned that the clock is unusable while a
    // commit is deferred, so the warning is emitted once per leadership term
    // rather than once per tick.
    bool clock_unavailable_warned = false;

    leader(size_t max_log_size, const class fsm& fsm_) : fsm(fsm_), log_limiter_semaphore(make_lw_shared<seastar::semaphore>(max_log_size)) {}
    leader(leader&&) = default;
    ~leader();
};

// Raft protocol finite state machine
//
// Most libraries separate themselves from implementations by
// providing an API to the environment of the Raft protocol, such
// as the database, the write ahead log and the RPC to peers.

// This callback based design has some  drawbacks:

// - some callbacks may be defined in blocking model; e.g.
//  writing log entries to disk, or persisting the current
//  term in the database; Seastar has no blocking IO and
//  would have to emulate it with fibers;
// - the API calls are spread over the state machine
//  implementation, which makes reasoning about the correctness
//  more difficult (what happens if the library is is accessed
//  concurrently by multiple users, which of these accesses have
//  to be synchronized; what if the callback fails, is the state
//  machine handling the error correctly?)
// - while using callbacks allow testing without a real network or disk,
//  it still complicates it, since one has to implement meaningful
//  mocks for most of the APIs.
//
// Seastar Raft instead implements an instance of Raft as
// in-memory state machine with a catch-all API step(message)
// method. The method handles any kind of input and performs the
// needed state machine state transitions. To get state machine output
// get_output() function has to be called. To check first if
// any new output is present, call has_output(). To wait for new
// new output events, use the sm_events condition variable passed
// to fsm constructor; fs` signals it each time new output may appear.
// The get_output() call produces an output
// object, which encapsulates a list of actions that must be
// performed until the next get_output() call can be made. The time is
// represented with a logical timer. The client is responsible for
// periodically invoking tick() method, which advances the state
// machine time and allows it to track such events as election or
// heartbeat timeouts.
class fsm {
    // id of this node
    server_id _my_id;
    // Human-readable tag for log messages (distinguishes raft instances)
    sstring _tag;
    // What state the server is in. The default is follower.
    std::variant<follower, candidate, leader> _state;
    // _current_term, _voted_for && _log are persisted in persistence
    // The latest term the server has seen.
    term_t _current_term;
    // Candidate id that received a vote in the current term (or
    // nil if none).
    server_id _voted_for;
    // Index of the highest log entry known to be committed.
    // Invariant: _commit_idx >= _log.get_snapshot().idx
    index_t _commit_idx;
    // Log entries; each entry contains a command for state machine,
    // and the term when the entry was received by the leader.
    log _log;
    // A possibly shared server failure detector.
    failure_detector& _failure_detector;
    // fsm configuration
    fsm_config _config;
    // This is set to true when leadership transfer process is aborted due to a timeout
    bool _abort_leadership_transfer = false;
    // Set if we want to actively search for a leader.
    // Can be true only if the leader is not known
    bool _ping_leader = false;
    // See decline_leadership().
    bool _declines_leadership = false;
    // LeaseGuard: whether our bounded clock was usable at the last tick, i.e.
    // whether we could hold a lease. Reported to the leader in
    // append_reply::clock_ok so it can hand leadership to a node that still can.
    //
    // Sampled once per tick rather than per reply on purpose: append_entries is
    // the hottest path in raft and a follower otherwise never reads the clock
    // (interval_now() is a syscall on the adjtimex backend), while the value
    // only feeds a leadership decision gated on the failure persisting for
    // multiples of delta -- a tick of staleness cannot matter.
    bool _clock_ok = false;
    // LeaseGuard: elapsed-time reading at which our clock last became unusable,
    // or empty while it is usable. A leader with no clock can serve no local
    // reads, stamp nothing and renew nothing, so once this has persisted we hand
    // leadership to a replica whose clock works. Measured on the monotonic clock
    // precisely because the clock being judged is the one that failed. Never set
    // while leases are off.
    std::optional<mono_clock::time_point> _clock_unusable_since;
    // memory_usage_of() the first entry the last append_request that carried
    // entries had no room for, or 0 if it had room for all of them. The log is
    // contiguous, so it is the entry a leader has to send us next.
    //
    // A new leader may have a different entry at that index, so the value is
    // stale until that leader sends us entries. It never makes us report full
    // to that leader: every request it sends us until we accept one carries
    // entries, since it starts at the dummy it appends on election and walks
    // back from there. One that does not match our log is rejected with
    // log_full = false, and the first one that matches goes through
    // maybe_append(), which overwrites the value before the reply reports
    // log_full.
    size_t _refused_entry_size = 0;
    // The value of log_is_full() report_log_full() last reported to a leader.
    // Its log lines mark the transitions, and apply_snapshot() prods the leader
    // to resume while it is true and the log has room.
    bool _log_full_reported = false;
    // Pace the two lines report_log_full() logs, one per direction of the
    // transition: a follower whose state machine stays slow crosses the limit
    // once per snapshot cycle.
    seastar::logger::rate_limit _log_full_rate_limit{std::chrono::seconds(10)};
    seastar::logger::rate_limit _log_has_room_rate_limit{std::chrono::seconds(10)};

    // Stores the last state observed by get_output().
    // Is updated with the actual state of the FSM after
    // fsm_output is created.
    struct last_observed_state {
        term_t _current_term;
        server_id _voted_for;
        index_t _commit_idx;
        index_t _last_conf_idx;
        term_t _last_term;
        bool _abort_leadership_transfer;

        bool is_equal(const fsm& fsm) const {
            return _current_term == fsm._current_term && _voted_for == fsm._voted_for &&
                _commit_idx == fsm._commit_idx &&
                _last_conf_idx == fsm._log.last_conf_idx() &&
                _last_term == fsm._log.last_term() &&
                _abort_leadership_transfer == fsm._abort_leadership_transfer;
        }

        void advance(const fsm& fsm) {
            _current_term = fsm._current_term;
            _voted_for = fsm._voted_for;
            _commit_idx = fsm._commit_idx;
            _last_conf_idx = fsm._log.last_conf_idx();
            _last_term = fsm._log.last_term();
            _abort_leadership_transfer = fsm._abort_leadership_transfer;
        }
    } _observed;

    // The next state that will be returned by get_output();
    fsm_output _output;
    // The index of the last log entry get_output() returned, or of the last
    // entry of the log the fsm started with.
    index_t _output_last_idx;

    logical_clock _clock;
    // Start of the current election epoch - a time point relative
    // to which we expire election timeout.
    logical_clock::time_point _last_election_time = logical_clock::min();
    // A random value in range [election_timeout + 1, 2 * election_timeout),
    // reset on each term change. For testing, it's necessary to have the value
    // at election_timeout without becoming a candidate.
    logical_clock::duration _randomized_election_timeout = ELECTION_TIMEOUT + logical_clock::duration{1};
    // The tick on which this server found that it knows no leader. Unset while it knows one.
    std::optional<logical_clock::time_point> _no_leader_since;

private:
    // Holds all replies to AppendEntries RPC which are not
    // yet sent out. If AppendEntries request is accepted, we must
    // withhold a reply until the respective entry is persisted in
    // the log. Otherwise, e.g. when we receive AppendEntries with
    // an older term, we may reject it immediately.
    // Either way all replies are appended to this queue first.
    //
    // 3.3 Raft Basics
    // If a server receives a request with a stale term number, it
    // rejects the request.
    // TLA+ line 328
    utils::chunked_vector<std::pair<server_id, rpc_message>> _messages;

    // Signaled when there is a IO event to process.
    seastar::condition_variable& _sm_events;

    server_stats& _stats;

    // Called when one of the replicas advances its match index
    // so it may be the case that some entries are committed now.
    // Signals _sm_events. May resign leadership if we committed
    // a configuration change.
    void maybe_commit();
    // LeaseGuard: true if the deposed leader's lease is known to be more than
    // delta old, so it is safe to advance the commit index past all prior-term
    // entries. Uses the deposed entry's own recorded interval when it is still
    // in the in-memory log, otherwise a delta wait since this node became
    // leader. An unsynchronized clock only delays this -- the elapsed-time path
    // still discharges it a little over delta after the election -- so it never
    // defers indefinitely. With leases disabled only the elapsed-time path is
    // used.
    // Precondition: is_leader(), defers_for_prev_term_lease(),
    // last_prev_term_idx > 0.
    bool prev_term_lease_expired();
    // LeaseGuard: true if this leader currently holds a valid lease, i.e. its
    // newest committed entry (which the caller has verified is in the current
    // term) is present in memory, carries a recorded interval, and is less than
    // delta old. When true the leader may serve a linearizable read locally
    // without a quorum round-trip. Precondition: is_leader().
    bool can_serve_lease_read();
    // LeaseGuard: samples the clock into _clock_ok and _clock_unusable_since. A
    // no-op unless leases are enabled.
    void sample_clock();
    // LeaseGuard: whether our clock has been unusable long enough to hand the
    // leadership away. False unless leases are enabled.
    bool clock_lost() const;
    // The first of the priority members which can vote and, if `skip_dead`, is not
    // reported dead by the failure detector; nullopt if there is none.
    std::optional<server_id> preferred_leader(bool skip_dead) const;
    // A server's position in the priority list. Servers outside the list share the
    // position past its end.
    size_t priority_of(server_id id) const;
    // Among the other voters matching pred, the one which would lead best, or null.
    // Precondition: is_leader().
    template <typename Pred>
    const follower_progress* best_leader(Pred pred) const;
    struct handover {
        server_id target;
        // Why the leadership moves; logged.
        const char* reason;
    };
    // Whether to start handing the leadership over now, and to whom.
    // Precondition: is_leader().
    std::optional<handover> handover_target() const;
    // Acts on handover_target(), unless backing off after a previous attempt.
    // Precondition: is_leader(), not already stepping down.
    void maybe_transfer_leadership();
    // Check if the randomized election timeout has expired.
    bool is_past_election_timeout() const {
        return election_elapsed() >= _randomized_election_timeout;
    }

    // A helper to send any kind of RPC message.
    template <typename Message>
    void send_to(server_id to, Message&& m) {
        static_assert(std::is_rvalue_reference<decltype(m)>::value, "must be rvalue");
        _messages.push_back(std::make_pair(to, std::move(m)));
        _sm_events.signal();
    }

    // Records a change of the server's role, or of the leader a follower has.
    void mark_state_changed() {
        _output.state_changed = true;
        _sm_events.signal();
    }

    // A helper to update the FSM's current term.
    void update_current_term(term_t current_term);

    // True if LeaseGuard leader leases are enabled for this fsm.
    bool leaseguard_enabled() const noexcept {
        return _config.leaseguard && _config.leaseguard->enabled;
    }
    // True if a leader defers committing until a deposed leader's lease has
    // expired: whenever LeaseGuard is configured, enabled or not.
    bool defers_for_prev_term_lease() const noexcept {
        return _config.leaseguard.has_value();
    }
    // The bounded-uncertainty time interval to stamp on a new log entry, or
    // nullopt when leases are disabled or the clock is unsynchronized.
    std::optional<time_bounds> lease_time_now() const {
        if (!leaseguard_enabled()) {
            return std::nullopt;
        }
        return _config.leaseguard->clock.interval_now();
    }

    void check_is_leader() const {
        if (!is_leader()) {
            throw not_a_leader(current_leader());
        }
    }

    bool is_stepping_down() const {
        return is_leader() && bool(leader_state().stepdown);
    }

    void become_leader();

    void become_candidate(bool is_prevote, bool is_leadership_transfer = false);
    // Send ping messages (append_reply rejected) to all peers to solicit
    // a response from the leader. Called from ping_leader() and tick().
    void send_ping_messages();

    // Controls whether the follower has been responsive recently,
    // so it makes sense to send more data to it.
    bool can_send_to(const follower_progress& progress);
    // Replicate entries to a follower. If there are no entries to send
    // and allow_empty is true, send a heartbeat.
    void replicate_to(follower_progress& progress, bool allow_empty);
    // Send an empty append_entries request to a follower which reported a full
    // log, bypassing follower_progress::can_send_to(). Sends no entries, so it
    // cannot grow the follower's log; it refreshes follower_progress::log_full
    // and carries leader_commit_idx so that the follower can drain what it
    // already has.
    void send_throttled_heartbeat(follower_progress& progress);
    // Return log_is_full(), logging whenever the answer changes since the last
    // time we reported it to a leader. Used to fill in append_reply::log_full.
    bool report_log_full();
    void replicate();
    void append_entries(server_id from, append_request&& append_request);

    // Precondition: `is_leader() && reply.current_term == _current_term`
    void append_entries_reply(server_id from, append_reply&& reply);

    void request_vote(server_id from, vote_request&& vote_request);
    void request_vote_reply(server_id from, vote_reply&& vote_reply);
    void maybe_resend_vote_request(server_id to);

    void install_snapshot_reply(server_id from, snapshot_reply&& reply);

    // Called on a follower with a new known leader commit index.
    // Advances the follower's commit index up to all log-stable
    // entries, known to be committed.
    void advance_commit_idx(index_t leader_commit_idx);
    // Called after log entries in FSM output are considered persisted.
    // Produces new FSM output.
    void advance_stable_idx(index_t idx);
    // Tick implementation on a leader
    void tick_leader();

    void reset_election_timeout();

    candidate& candidate_state() {
        return std::get<candidate>(_state);
    }

    const candidate& candidate_state() const {
        return std::get<candidate>(_state);
    }

    follower& follower_state() {
        return std::get<follower>(_state);
    }

    const follower& follower_state() const {
        return std::get<follower>(_state);
    }

    void send_timeout_now(server_id);

    // Issue the next read identifier
    read_id next_read_id() {
        SCYLLA_ASSERT(is_leader());
        ++leader_state().last_read_id;
        leader_state().last_read_id_changed = true;
        _sm_events.signal();
        return leader_state().last_read_id;
    }

    // Send read_quorum message to all voting members
    void broadcast_read_quorum(read_id);

    // Process received read_quorum_reply on a leader
    void handle_read_quorum_reply(server_id, const read_quorum_reply&);
protected: // For testing

    void become_follower(server_id leader);

    leader& leader_state() {
        return std::get<leader>(_state);
    }

    const leader& leader_state() const {
        return std::get<leader>(_state);
    }

    log& get_log() {
        return _log;
    }

public:
    class memory_permit {
    private:
        lw_shared_ptr<seastar::semaphore> _semaphore;
        seastar::semaphore_units<> _units;

        memory_permit(lw_shared_ptr<seastar::semaphore> semaphore, seastar::semaphore_units<> units)
                : _semaphore(std::move(semaphore)), _units(std::move(units))
        {}

    public:
        size_t release() {
            return _units.release();
        }

        memory_permit() = default;
        friend class fsm;
    };

    explicit fsm(server_id id, sstring tag, term_t current_term, server_id voted_for, log log,
            index_t commit_idx, failure_detector& failure_detector, fsm_config conf,
            seastar::condition_variable& sm_events, server_stats& stats);

    bool is_leader() const {
        return std::holds_alternative<leader>(_state);
    }
    bool is_follower() const {
        return std::holds_alternative<follower>(_state);
    }
    bool is_candidate() const {
        return std::holds_alternative<candidate>(_state);
    }
    std::string_view current_state() const {
        static constexpr std::string_view leader_state = "Leader";
        static constexpr std::string_view follower_state = "Follower";
        static constexpr std::string_view candidate_state = "Candidate";
        if (is_leader()) {
            return leader_state;
        }
        return is_follower() ? follower_state : candidate_state;
    }
    bool is_prevote_candidate() const {
        return is_candidate() && std::get<candidate>(_state).is_prevote;
    }
    size_t state_to_metric() const {
        return _state.index();
    }
    // Everything reported about this server on demand. The applied index and
    // the entries waiting for their turn to be appended are the caller's to add.
    server_status get_status() const;
    index_t log_last_idx() const {
        return _log.last_idx();
    }
    term_t log_last_term() const {
        return _log.last_term();
    }
    index_t commit_idx() const {
        return _commit_idx;
    }
    std::optional<term_t> log_term_for(index_t idx) const {
        return _log.term_for(idx);
    }
    index_t log_last_snapshot_idx() const {
        return _log.get_snapshot().idx;
    }
    index_t log_last_conf_idx() const {
        return _log.last_conf_idx();
    }

    // Return the last configuration entry with index smaller than or equal to `idx`.
    // Precondition: `log_last_idx()` >= `idx` >= `log_last_snapshot_idx()`.
    const configuration& log_last_conf_for(index_t idx) const {
        return _log.last_conf_for(idx);
    }

    server_id current_leader() const {
        if (is_leader()) {
            return _my_id;
        } else if (is_candidate()) {
            return {};
        } else {
            return follower_state().current_leader;
        }
    }

    // Forget the leader this follower knows of, so that current_leader()
    // is empty until a leader sends us a message again. For a caller which
    // knows from outside of raft that the reported leader is gone - e.g. it
    // was removed from the configuration - but this follower hasn't heard
    // from the new leader yet. Does nothing on a leader or a candidate.
    void forget_leader() {
        if (is_follower() && current_leader()) {
            follower_state().current_leader = server_id{};
            mark_state_changed();
        }
    }

    // Ask to search for a leader if one is not known.
    // Immediately sends ping messages to all peers and keeps pinging
    // on subsequent ticks until a leader is found.
    void ping_leader() {
        SCYLLA_ASSERT(!current_leader());
        _ping_leader = true;
        send_ping_messages();
    }

    // Call this function to wait for the total size in bytes of log entries to
    // go below max_log_size.
    // Can only be called on a leader. Counts a wait that had to block in the server stats.
    // On abort throws `semaphore_aborted`.
    future<memory_permit> wait_for_memory_permit(seastar::abort_source* as, size_t size);

    // Return current configuration.
    const configuration& get_configuration() const;

    // Add an entry to in-memory log. The entry has to be
    // committed to the persistent Raft log afterwards.
    template<typename T> const log_entry& add_entry(T command);

    // Check if there is any state machine output
    // that `get_output()` will return.
    bool has_output() const;

    // Get state machine output, if there is any. Doesn't
    // wait. It is public for use in testing.
    // May throw on allocation failure, but leaves state machine
    // in the same state in that case
    fsm_output get_output();

    // Called to advance virtual clock of the protocol state machine.
    void tick();

    // Feed one Raft RPC message into the state machine.
    // Advances the state machine state and generates output,
    // accessible via get_output().
    template <typename Message>
    void step(server_id from, Message&& msg);

    template <typename Message>
    void step(server_id from, const leader& s, Message&& msg);
    template <typename Message>
    void step(server_id from, const candidate& s, Message&& msg);
    template <typename Message>
    void step(server_id from, const follower& s, Message&& msg);

    // This function can be called on a leader only.
    // When called it makes the leader to stop accepting
    // new requests and waits for one of the voting followers
    // to be fully up-to-date. When such follower appears it
    // sends timeout_now rpc to it and makes it initiate new election.
    // Can be used for leader stepdown if new configuration does not contain
    // current leader.
    // If a target is selected, the leadership transfer will be attempted to that target only.
    // The target must be a voting member of the current configuration other than the leader
    // itself. Nobody but the target is ever sent timeout_now, so any other target leaves the
    // transfer with no one to hand leadership to. It then waits out `timeout` with the log limiter
    // consumed - the group takes no writes for that whole time - before tick_leader() cancels it.
    void transfer_leadership(logical_clock::duration timeout = logical_clock::duration(0), server_id target = {});
    // Replaces fsm_config::priority_members. A leader acts on the new list at once.
    void set_priority_members(std::vector<server_id> members);
    // From now on this server starts no election, not even when a leader asks it to
    // with timeout_now.
    void decline_leadership();

    void stop();

    term_t get_current_term() const {
        return _current_term;
    }

    // How much time has passed since last election or last
    // time we heard from a valid leader.
    logical_clock::duration election_elapsed() const {
        return _clock.now() - _last_election_time;
    }

    // How long this server has known no leader, zero while it knows one. A tick checks
    // for the leader, so the count may start up to a tick after the leader is lost.
    logical_clock::duration no_leader_for() const {
        if (!_no_leader_since) {
            return logical_clock::duration{0};
        }
        return _clock.now() - *_no_leader_since;
    }

    bool has_quorum() const;

    // This call will update the log to point to the new snapshot
    // and will truncate the log prefix so that the number of
    // remaining applied entries is <= max_trailing_entries and their total size is <= max_trailing_bytes.
    // Returns false if the snapshot is older than existing one,
    // the passed snapshot will be dropped in this case.
    bool apply_snapshot(snapshot_descriptor snp, size_t max_trailing_entries, size_t max_trailing_bytes, bool local);

    std::optional<std::pair<read_id, index_t>> start_read_barrier(server_id requester);

    size_t in_memory_log_size() const {
        return _log.in_memory_size();
    }

    size_t log_memory_usage() const {
        return _log.memory_usage();
    };

    // Returns the log entry at the given index, which must be present in
    // the log: above the last snapshot index and at most the last index
    // (it is a programming error otherwise, the function will abort).
    const log_entry_ptr& log_entry_at(index_t idx) {
        return _log[idx.value()];
    }

    // True if the applier fiber can shrink the log on its own: it takes a
    // snapshot whenever log_is_full() and it has applied past the snapshot
    // index, and it applies only committed entries, so something has to be
    // committed above the snapshot.
    //
    // While this is false append_entries() lets one entry through per request;
    // see max_follower_log_size for the bound that costs.
    bool can_shrink_log() const {
        return _commit_idx > _log.get_snapshot().idx;
    }

    // True if the entry a leader has to send us next does not fit into
    // max_follower_log_size, so we will refuse it until a snapshot shrinks the
    // log. Reported to the leader in every append_reply, so it can stop
    // replicating to us. Turns false by itself once the log has room for that
    // entry. Always false if the limit is disabled.
    //
    // Requires can_shrink_log(): while we cannot shrink we let one entry
    // through per request, so the flag would promise a refusal we do not make.
    // A leader that stops replicating on that promise can commit nothing - not
    // its election dummy, nor the entries that overwrite a diverged tail of our
    // log - and those are what let us shrink again.
    bool log_is_full() const {
        return _config.max_follower_log_size != 0 &&
               _log.memory_usage() + _refused_entry_size > _config.max_follower_log_size &&
               can_shrink_log();
    }

    server_id id() const { return _my_id; }

    friend fmt::formatter<fsm>;
    friend leader;
};

template <typename Message>
void fsm::step(server_id from, const leader& s, Message&& msg) {
    if constexpr (std::is_same_v<Message, append_request>) {
        // We are here if we got AppendEntries RPC with our term
        // but this is impossible since we are the leader and
        // locally applied entries do not go via the RPC. Just ignore it.
    } else if constexpr (std::is_same_v<Message, append_reply>) {
        append_entries_reply(from, std::move(msg));
    } else if constexpr (std::is_same_v<Message, vote_request>) {
        request_vote(from, std::move(msg));
    } else if constexpr (std::is_same_v<Message, install_snapshot>) {
        send_to(from, snapshot_reply{.current_term = _current_term,
                     .success = false });
    } else if constexpr (std::is_same_v<Message, snapshot_reply>) {
        install_snapshot_reply(from, std::move(msg));
    } else if constexpr (std::is_same_v<Message, read_quorum_reply>) {
        handle_read_quorum_reply(from, msg);
    }
}

template <typename Message>
void fsm::step(server_id from, const candidate& c, Message&& msg) {
    if constexpr (std::is_same_v<Message, vote_request>) {
        request_vote(from, std::move(msg));
    } else if constexpr (std::is_same_v<Message, vote_reply>) {
        request_vote_reply(from, std::move(msg));
    } else if constexpr (std::is_same_v<Message, install_snapshot>) {
        send_to(from, snapshot_reply{.current_term = _current_term,
                     .success = false });
    } else if constexpr (std::is_same_v<Message, append_reply>) {
        maybe_resend_vote_request(from);
    }
}

template <typename Message>
void fsm::step(server_id from, const follower& c, Message&& msg) {
    if constexpr (std::is_same_v<Message, append_request>) {
        append_entries(from, std::move(msg));
    } else if constexpr (std::is_same_v<Message, vote_request>) {
        request_vote(from, std::move(msg));
    } else if constexpr (std::is_same_v<Message, install_snapshot>) {
        send_to(from, snapshot_reply{.current_term = _current_term,
                    .success = apply_snapshot(std::move(msg.snp), 0, 0, false)});
    } else if constexpr (std::is_same_v<Message, timeout_now>) {
        // Leadership transfers never use pre-vote; we know we are not
        // recovering from a partition so there is no need for the
        // extra round trip.
        become_candidate(false, true);
    } else if constexpr (std::is_same_v<Message, read_quorum>) {
        logger.trace("[{}] receive read_quorum from {} for read id {}", _tag, from, msg.id);
        advance_commit_idx(msg.leader_commit_idx);
        send_to(from, read_quorum_reply{_current_term, _commit_idx, msg.id});
    }
}

template <typename Message>
void fsm::step(server_id from, Message&& msg) {
    if (from == _my_id) {
        on_internal_error(logger, "fsm cannot process messages from itself");
    }
    static_assert(std::is_rvalue_reference<decltype(msg)>::value, "must be rvalue");
    // 4.1. Safety
    // Servers process incoming RPC requests without consulting
    // their current configurations.

    // 3.3. Raft basics.
    //
    // Current terms are exchanged whenever servers
    // communicate; if one server’s current term is smaller
    // than the other’s, then it updates its current term to
    // the larger value. If a candidate or leader discovers
    // that its term is out of date, it immediately reverts to
    // follower state. If a server receives a request with
    // a stale term number, it rejects the request.
    if (msg.current_term > _current_term) {
        server_id leader{};

        logger.trace("{} [term: {}] received a message with higher term from {} [term: {}]",
            _tag, _current_term, from, msg.current_term);

        if constexpr (std::is_same_v<Message, append_request> ||
                      std::is_same_v<Message, install_snapshot> ||
                      std::is_same_v<Message, read_quorum>) {
            leader = from;
        } else if constexpr (std::is_same_v<Message, read_quorum_reply> ) {
            // Got a reply to read barrier with higher term. This should not happen.
            // Log and ignore
            logger.error("{} [term: {}] ignoring read barrier reply with higher term {}",
                _tag, _current_term, msg.current_term);
            return;
        }

        bool ignore_term = false;
        if constexpr (std::is_same_v<Message, vote_request>) {
            // Do not update term on prevote request
            ignore_term = msg.is_prevote;
        } else if constexpr (std::is_same_v<Message, vote_reply>) {
            // We send pre-vote requests with a term in our future. If the
            // pre-vote is granted, we will increment our term when we get a
            // quorum. If it is not, the term comes from the node that
            // rejected our vote so we should become a follower at the new
            // term.
            ignore_term = msg.is_prevote && msg.vote_granted;
        }

        if (!ignore_term) {
            become_follower(leader);
            update_current_term(msg.current_term);
        }
    } else if (msg.current_term < _current_term) {
        if constexpr (std::is_same_v<Message, append_request> || std::is_same_v<Message, read_quorum>) {
            // Instructs the leader to step down.
            append_reply reply{_current_term, _commit_idx, append_reply::rejected{index_t{}, _log.last_idx()}};
            send_to(from, std::move(reply));
        } else if constexpr (std::is_same_v<Message, install_snapshot>) {
            send_to(from, snapshot_reply{.current_term = _current_term,
                    .success = false});
        } else if constexpr (std::is_same_v<Message, vote_request>) {
            if (msg.is_prevote) {
                send_to(from, vote_reply{_current_term, false, true});
            }
        } else if constexpr (std::is_same_v<Message, append_reply>) {
            // A peer that is looking for a leader pings us with a stale-term
            // append_reply (see ping_leader()/send_ping_messages()). If we are a
            // candidate and that peer hasn't responded to our vote request yet,
            // re-send it: the peer is clearly alive now and our original request
            // may have been lost (e.g. the peer's raft server wasn't ready when we
            // first became a candidate). We skip peers that already responded for
            // this term -- re-sending to them would be pointless (a vote is final
            // for a term), though it would be harmless since the receiver is
            // idempotent.
            if (is_candidate()) {
                maybe_resend_vote_request(from);
            }
        } else {
            // Ignore other cases
            logger.trace("{} [term: {}] ignored a message with lower term from {} [term: {}]",
                _tag, _current_term, from, msg.current_term);
        }
        return;

    } else /* _current_term == msg.current_term */ {
        if constexpr (std::is_same_v<Message, append_request> ||
                      std::is_same_v<Message, install_snapshot> ||
                      std::is_same_v<Message, read_quorum>) {
            if (is_candidate()) {
                // 3.4 Leader Election
                // While waiting for votes, a candidate may receive an AppendEntries
                // RPC from another server claiming to be leader. If the
                // leader’s term (included in its RPC) is at least as large as the
                // candidate’s current term, then the candidate recognizes the
                // leader as legitimate and returns to follower state.
                become_follower(from);
            } else if (current_leader() == server_id{}) {
                // Earlier we changed our term to match a candidate's
                // term. Now we get the first message from the
                // newly elected leader. Keep track of the current
                // leader to avoid starting an election if the
                // leader becomes idle.
                follower_state().current_leader = from;
                _ping_leader = false;
                _no_leader_since.reset();
                mark_state_changed();
            }

            // 3.4. Leader election
            // A server remains in follower state as long as it receives
            // valid RPCs from a leader.
            _last_election_time = _clock.now();

            if (current_leader() != from) {
                on_internal_error_noexcept(logger, format(
                    "Got append request/install snapshot/read_quorum from an unexpected leader,"
                    " expected leader: {}, message from: {}", current_leader(), from));
            }
        }
    }

    auto visitor = [this, from, msg = std::move(msg)](const auto& state) mutable {
        this->step(from, state, std::move(msg));
    };

    std::visit(visitor, _state);
}

} // namespace raft

template <> struct fmt::formatter<raft::fsm> : fmt::formatter<string_view> {
    auto format(const raft::fsm&, fmt::format_context& ctx) const -> decltype(ctx.out());
};
