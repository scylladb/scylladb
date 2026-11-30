/*
 * Copyright (C) 2020-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#include "fsm.hh"
#include <random>
#include <seastar/core/coroutine.hh>
#include "raft/raft.hh"
#include "utils/assert.hh"
#include "utils/error_injection.hh"

namespace raft {

leader::~leader() {
    if (log_limiter_semaphore) {
        log_limiter_semaphore->broken(not_a_leader(fsm.current_leader()));
    }
}

fsm::fsm(server_id id, sstring tag, term_t current_term, server_id voted_for, log log,
        index_t commit_idx, failure_detector& failure_detector, fsm_config config,
        seastar::condition_variable& sm_events, server_stats& stats) :
        _my_id(id), _tag(std::move(tag)),
        _current_term(current_term), _voted_for(voted_for),
        _log(std::move(log)), _failure_detector(failure_detector), _config(config), _sm_events(sm_events),
        _stats(stats) {
    if (id == raft::server_id{}) {
        throw std::invalid_argument("raft::fsm: raft instance cannot have id zero");
    }
    // The snapshot can not contain uncommitted entries
    _commit_idx = _log.get_snapshot().idx;
    _observed.advance(*this);
    // After we observed the state advance commit_idx to persisted one (if provided)
    // so that the log can be replayed
    _commit_idx = std::max(_commit_idx, commit_idx);

    // Otherwise sampled on tick, but the first election timer is armed below.
    sample_clock();

    // A node "starts as a candidate" -- calls an election immediately instead of
    // waiting for the randomized election timeout, skipping prevoting since there
    // is no existing leader to disrupt. This happens for the sole voter of a
    // single-node group (the only possible leader), and, when fast bootstrap is
    // enabled (fast_bootstrap_seed is set), for one deterministically chosen voter
    // of a fresh multi-node group (empty log, last_idx() == 0). Choosing a single
    // node avoids all nodes racing to call an election at once (wasting a term,
    // risking split votes). The chosen one is the preferred leader if there is one,
    // otherwise the voter at rank (seed % num_voters) in ascending server_id order;
    // every node derives the same choice without coordination. A caller managing many
    // groups can vary the seed per group to rotate leadership across nodes; seed 0
    // picks the smallest-id voter. A bare
    // fsm (e.g. in unit tests) leaves the seed unset and starts as a follower;
    // raft::server sets it. A multi-node node with a non-empty log has already
    // participated and takes the normal timeout path.
    const bool start_as_candidate = std::invoke([&] {
        const auto& cfg = _log.get_configuration();
        if (!cfg.can_vote(_my_id)) {
            return false;
        }
        if (cfg.current.size() == 1) {
            return true;
        }
        if (!_config.fast_bootstrap_seed.has_value() || _log.last_idx() != index_t{0}) {
            return false;
        }
        // Bootstrap the leadership where it would end up anyway - on the holder of the
        // reserved election timeout slot - instead of making the group hand it over later.
        // The preferred leader declines when its clock is unusable, as it declines its
        // slot; nobody else steps in, and the group waits out an election timeout.
        // Liveness is not consulted: right after start the failure detector has seen
        // nobody yet, so every server would elect itself.
        if (const auto preferred = preferred_leader(false)) {
            return *preferred == _my_id && (!leaseguard_enabled() || _clock_ok);
        }
        unsigned voters = 0;
        unsigned rank = 0;
        for (const auto& m : cfg.current) {
            if (!m.can_vote) {
                continue;
            }
            if (m.addr.id < _my_id) {
                ++rank;
            }
            ++voters;
        }
        return rank == *_config.fast_bootstrap_seed % voters;
    });
    logger.trace("fsm[{}]: starting, current term {}, log length {}, commit index {}, start_as_candidate {}",
            _tag, _current_term, _log.last_idx(), _commit_idx, start_as_candidate);

    if (start_as_candidate) {
        become_candidate(false);
    }
}

future<fsm::memory_permit> fsm::wait_for_memory_permit(seastar::abort_source* as, size_t size) {
    check_is_leader();

    auto sm = leader_state().log_limiter_semaphore;
    if (auto units = try_get_units(*sm, size)) {
        return make_ready_future<memory_permit>(memory_permit(std::move(sm), std::move(*units)));
    }
    // A leadership transfer takes all the log memory to stop admitting
    // entries, so waiting through one is not a shortage of log memory.
    if (!is_stepping_down()) {
        _stats.log_limiter_waits++;
    }
    auto f_units = as ? get_units(*sm, size, *as) : get_units(*sm, size);
    return f_units.then([sm = std::move(sm)] (auto&& units) mutable {
        return memory_permit(std::move(sm), std::move(units));
    });
}

server_status fsm::get_status() const {
    server_status status {
        .is_leader = is_leader(),
        .state = state_to_metric(),
        .in_memory_log_size = in_memory_log_size(),
        .log_memory_usage = log_memory_usage(),
        .log_full = log_is_full(),
        .last_idx = _log.last_idx(),
        .last_term = _log.last_term(),
        .commit_idx = _commit_idx,
        .last_snapshot_idx = _log.get_snapshot().idx,
        .last_snapshot_term = _log.get_snapshot().term,
    };
    if (!is_leader()) {
        return status;
    }
    if (!is_stepping_down()) {
        status.log_limiter_waiters = leader_state().log_limiter_semaphore->waiters();
    }
    for (const auto& [id, progress] : leader_state().tracker) {
        if (id == _my_id || progress.can_send_to() || !_failure_detector.is_alive(id)) {
            continue;
        }
        if (progress.log_full) {
            status.blocked.log_full++;
            continue;
        }
        switch (progress.state) {
        case follower_progress::state::PROBE:
            status.blocked.probe++;
            break;
        case follower_progress::state::PIPELINE:
            status.blocked.pipeline_full++;
            break;
        case follower_progress::state::SNAPSHOT:
            status.blocked.snapshot++;
            break;
        }
    }
    return status;
}

const configuration& fsm::get_configuration() const {
    return _log.get_configuration();
}

template<typename T>
const log_entry& fsm::add_entry(T command) {
    // It's only possible to add entries on a leader.
    check_is_leader();
    if (leader_state().stepdown) {
        // A leader that is stepping down should not add new entries
        // to its log (see 3.10), but it still does not know who the new
        // leader will be.
        throw not_a_leader({});
    }

    if constexpr (std::is_same_v<T, configuration>) {
        // Do not permit changes which would render the cluster
        // unusable, such as transitioning to an empty configuration or
        // one with no voters.
        raft::configuration::check(command.current);
        if (_log.last_conf_idx() > _commit_idx ||
            _log.get_configuration().is_joint()) {
            // 4.1. Cluster membership changes/Safety.
            //
            // Leaders avoid overlapping configuration changes by
            // not beginning a new change until the previous
            // change’s entry has committed. It is only safe to
            // start another membership change once a majority of
            // the old cluster has moved to operating under the
            // rules of C_new.
            logger.trace("[{}] A{}configuration change at index {} is not yet committed (config {}) (commit_idx: {})",
                _tag, _log.get_configuration().is_joint() ? " joint " : " ",
                _log.last_conf_idx(), _log.get_configuration(), _commit_idx);
            throw conf_change_in_progress();
        }
        // 4.3. Arbitrary configuration changes using joint consensus
        //
        // When the leader receives a request to change the
        // configuration from C_old to C_new , it stores the
        // configuration for joint consensus (C_old,new) as a log
        // entry and replicates that entry using the normal Raft
        // mechanism.
        configuration tmp(_log.get_configuration());
        tmp.enter_joint(command.current);
        command = std::move(tmp);

        logger.trace("[{}] appending joint config entry at {}: {}", _tag, _log.next_idx(), command);
    }

    utils::get_local_injector().inject("fsm::add_entry/test-failure",
                                       [] { throw std::runtime_error("fsm::add_entry/test-failure"); });

    // LeaseGuard: stamp the entry with the leader's current time interval so
    // that future leaders can reason about this lease's age. Empty when leases
    // are disabled or the clock is unsynchronized.
    _log.emplace_back(seastar::make_lw_shared<log_entry>(
            {_current_term, _log.next_idx(), std::move(command), lease_time_now()}));
    _sm_events.signal();

    if constexpr (std::is_same_v<T, configuration>) {
        // 4.1. Cluster membership changes/Safety.
        //
        // The new configuration takes effect on each server as
        // soon as it is added to that server’s log: the C_new
        // entry is replicated to the C_new servers, and
        // a majority of the new configuration is used to
        // determine the C_new entry’s commitment.
        leader_state().tracker.set_configuration(_log.get_configuration(), _log.last_idx());
    }

    return *_log[_log.last_idx().value()];
}

template const log_entry& fsm::add_entry(command command);
template const log_entry& fsm::add_entry(configuration command);
template const log_entry& fsm::add_entry(log_entry::dummy dummy);

void fsm::advance_commit_idx(index_t leader_commit_idx) {

    auto new_commit_idx = std::min(leader_commit_idx, _log.last_idx());

    logger.trace("advance_commit_idx[{}]: leader_commit_idx={}, new_commit_idx={}",
        _tag, leader_commit_idx, new_commit_idx);

    if (new_commit_idx > _commit_idx) {
        _commit_idx = new_commit_idx;
        _sm_events.signal();
        logger.trace("advance_commit_idx[{}]: signal apply_entries: committed: {}",
            _tag, _commit_idx);
    }
}


void fsm::update_current_term(term_t current_term)
{
    SCYLLA_ASSERT(_current_term < current_term);
    _current_term = current_term;
    _voted_for = server_id{};
}

std::optional<server_id> fsm::preferred_leader(bool skip_dead) const {
    const configuration& cfg = _log.get_configuration();
    for (const auto& id : _config.priority_members) {
        if (cfg.can_vote(id) && (!skip_dead || id == _my_id || _failure_detector.is_alive(id))) {
            return id;
        }
    }
    return std::nullopt;
}

void fsm::reset_election_timeout() {
    static thread_local std::default_random_engine re{std::random_device{}()};
    static thread_local std::uniform_int_distribution<logical_clock::rep> dist;

    // Timeout within range of [1, number of voters]
    const auto num_slots = std::max(ELECTION_TIMEOUT.count(),
            static_cast<logical_clock::rep>(configuration::voter_count(_log.get_configuration().current)));

    const auto preferred = preferred_leader(true);
    logical_clock::rep offset;
    if (preferred == _my_id && (!leaseguard_enabled() || _clock_ok)) {
        offset = 1;
    } else {
        // A preferred leader whose own clock is unusable could hold no lease, so it
        // declines its slot rather than win and have LeaseGuard hand the leadership away.
        // Strictly after the reserved slot, so the preferred leader is neither
        // preceded nor tied.
        const logical_clock::rep first_free = preferred ? 2 : 1;
        offset = dist(re, std::uniform_int_distribution<logical_clock::rep>::param_type{
                first_free, std::max(first_free, num_slots)});
    }
    _randomized_election_timeout = ELECTION_TIMEOUT + logical_clock::duration{offset};
}

void fsm::become_leader() {
    SCYLLA_ASSERT(!std::holds_alternative<leader>(_state));
    mark_state_changed();
    _state.emplace<leader>(_config.max_log_size, *this);

    // The semaphore is not used on the follower, so the limit could
    // be temporarily exceeded here, and the value of
    // the counter in the semaphore could become negative.
    // This is not a problem though as applier_fiber triggers a snapshot
    // if memory usage approaches the limit.
    // As _applied_idx moves forward, snapshots will eventually release
    // sufficient memory for at least one waiter (add_entry) to proceed.
    // The amount of memory used by log::apply_snapshot for trailing items
    // is limited by the condition
    // _config.snapshot_trailing_size <= _config.max_log_size - max_command_size,
    // which means that at least one command will eventually return from semaphore::wait.
    leader_state().log_limiter_semaphore->consume(_log.memory_usage());

    _last_election_time = _clock.now();
    _ping_leader = false;

    // LeaseGuard: at election time every existing log entry predates this
    // leader's term, so the newest of them is the deposed leader's lease. Record
    // its index (before we append our own dummy entry below) and the current
    // time, so we can defer committing until that lease is more than delta old.
    if (leaseguard_enabled()) {
        leader_state().last_prev_term_idx = _log.last_idx();
        leader_state().lease_wait_start = lease_time_now();
        // Anchor the elapsed-time fallback. Taken here, after the election has
        // completed, so it is a conservative lower bound on how long ago every
        // prior-term entry was created.
        leader_state().lease_wait_mono_start = _config.leaseguard->clock.monotonic_now();
        // No prior-term entry means no deposed lease to wait for, so the
        // deferred-commit restriction does not apply for this leadership term.
        leader_state().lease_wait_done = leader_state().last_prev_term_idx == index_t{0};
    } else if (defers_for_prev_term_lease()) {
        // Leases are disabled here, but a deposed leader may have had them
        // enabled and may still serve reads from its lease. A leader's lease
        // rests on the entry at its commit index. A leader that commits has
        // waited out every lease of an earlier term, so only a lease resting on
        // an entry at or above our commit index can still be live, and every
        // such entry is in our log. Wait if one of them carries a lease time.
        // Entries made by leaders with leases disabled carry none, so a group
        // whose leaders never enabled leases does not wait. The entry at our
        // commit index may be folded into a snapshot without a trailing copy;
        // its lease time is then unknown, so wait.
        auto& state = leader_state();
        state.last_prev_term_idx = _log.last_idx();
        state.lease_wait_mono_start = _config.leaseguard->clock.monotonic_now();
        bool may_hold_lease = _commit_idx > index_t{0} && _commit_idx < _log.first_idx();
        for (auto idx = std::max(_commit_idx, _log.first_idx()); !may_hold_lease && idx <= _log.last_idx(); ++idx) {
            may_hold_lease = _log[idx.value()]->lease_time.has_value();
        }
        state.lease_wait_done = !may_hold_lease;
    }

    // A leader bounds its log with log_limiter_semaphore instead, so drop any
    // outstanding "my log is full" state to avoid prodding a leader spuriously
    // if we step down later.
    _refused_entry_size = 0;
    _log_full_reported = false;
    // a new leader needs to commit at least one entry to make sure that
    // all existing entries in its log are committed as well. Also it should
    // send append entries RPC as soon as possible to establish its leadership
    // (3.4). Do both of those by committing a dummy entry.
    add_entry(log_entry::dummy());
    // set_configuration() begins replicating from the last entry
    // in the log.
    leader_state().tracker.set_configuration(_log.get_configuration(), _log.last_idx());
    leader_state().last_idx_at_prev_tick = _log.last_idx();
    logger.trace("fsm::become_leader() {} stable index: {} last index: {}",
        _tag, _log.stable_idx(), _log.last_idx());
}

void fsm::become_follower(server_id leader) {
    if (leader == _my_id) {
        on_internal_error(logger, "fsm cannot become a follower of itself");
    }
    if (!is_follower() || current_leader() != leader) {
        mark_state_changed();
    }
    // Note that current state should be destroyed only after the new one is
    // assigned. The exchange here guarantis that.
    std::exchange(_state, follower{.current_leader = leader});
    if (leader != server_id{}) {
        _ping_leader = false;
        _last_election_time = _clock.now();
    }
    // A former leader drops what it kept for the other members.
    drop_replicated_entries();
}

void fsm::become_candidate(bool is_prevote, bool is_leadership_transfer) {
    if (utils::get_local_injector().enter("avoid_being_raft_leader")) {
        become_follower(server_id{});
        return;
    }
    if (_declines_leadership) {
        return;
    }

    if (!std::holds_alternative<candidate>(_state)) {
        mark_state_changed();
    }
    // When starting a campaign we need to reset current leader otherwise
    // disruptive server prevention will stall an election if quorum of nodes
    // start election together since each one will ignore vote requests from others

    // Note that current state should be destroyed only after the new one is
    // assigned. The exchange here guarantis that.
    std::exchange(_state, candidate(_log.get_configuration(), is_prevote));

    // 3.4 Leader election
    //
    // A possible outcome is that a candidate neither wins nor
    // loses the election: if many followers become candidates at
    // the same time, votes could be split so that no candidate
    // obtains a majority. When this happens, each candidate will
    // time out and start a new election by incrementing its term
    // and initiating another round of RequestVote RPCs.
    _last_election_time = _clock.now();

    auto& votes = candidate_state().votes;

    const auto& voters = votes.voters();
    if (!voters.contains(_my_id)) {
        // We're not a voter in the current configuration (perhaps we completely left it).
        //
        // But sometimes, if we're transitioning between configurations
        // such that we were a voter in the previous configuration, we may still need
        // to become a candidate: the new configuration may be unable to proceed without us.
        //
        // For example, if Cold = {A, B}, Cnew = {B}, A is a leader, switching from Cold to Cnew,
        // and Cnew wasn't yet received by B, then B won't be able to win an election:
        // B will ask A for a vote because it is still in the joint configuration
        // and A won't grant it because B has a shorter log. A is the only node
        // that can become a leader at this point.
        //
        // However we can easily determine when we don't need to become a candidate:
        // If Cnew is already committed, that means that a quorum in Cnew had to accept
        // the Cnew entry, so there is a quorum in Cnew that can proceed on their own.
        //
        // Ref. Raft PhD 4.2.2.
        if (_log.last_conf_idx() <= _commit_idx) {
            // Cnew already committed, no need to become a candidate.
            become_follower(server_id{});
            return;
        }

        // The last configuration is not committed yet.
        // This means we must still have access to the previous configuration.
        // Become a candidate only if we were previously a voter.
        auto prev_cfg = _log.get_prev_configuration();
        SCYLLA_ASSERT(prev_cfg);
        if (!prev_cfg->can_vote(_my_id)) {
            // We weren't a voter before.
            become_follower(server_id{});
            return;
        }
    }

    term_t term{_current_term + term_t{1}};
    if (!is_prevote) {
        update_current_term(term);
    }
    // Replicate RequestVote
    for (const auto& server : voters) {
        if (server.id == _my_id) {
            // Vote for self.
            votes.register_vote(server.id, true);
            if (!is_prevote) {
                // Only record real votes
                _voted_for = _my_id;
            }
            // Already signaled _sm_events in update_current_term()
            continue;
        }
        logger.trace("{} [term: {}, index: {}, last log term: {}{}{}] sent vote request to {}",
            _tag, term, _log.last_idx(), _log.last_term(), is_prevote ? ", prevote" : "",
            is_leadership_transfer ? ", force" : "", server.id);

        send_to(server.id, vote_request{term, _log.last_idx(), _log.last_term(), is_prevote, is_leadership_transfer});
    }
    if (votes.tally_votes() == vote_result::WON) {
        // A single node cluster.
        if (is_prevote) {
            logger.trace("become_candidate[{}] won prevote", _tag);
            become_candidate(false);
        } else {
            logger.trace("become_candidate[{}] won vote", _tag);
            become_leader();
        }
    }
}

void fsm::send_ping_messages() {
    // We are a follower but a leader is not known. It will not be known
    // until a communication from a leader which (for an idle leader) may
    // not happen any time soon since we use external failure detector and
    // our leader does not send periodic empty append messages. By sending
    // a special append message reject we solicit a reply from a leader
    // (or trigger a vote request re-send from a candidate).
    auto& cfg = get_configuration();
    // If conf is joint it means a leader will send us a non joint one eventually
    if (!cfg.is_joint() && cfg.current.contains(_my_id)) {
        for (auto s : cfg.current) {
            if (s.can_vote && s.addr.id != _my_id && _failure_detector.is_alive(s.addr.id)) {
                logger.trace("[{}]: searching for a leader. Pinging {}", _tag, s.addr.id);
                send_to(s.addr.id, append_reply{_current_term, _commit_idx, append_reply::rejected{index_t{0}, index_t{0}}, _clock_ok});
            }
        }
    }
}

bool fsm::has_output() const {
    logger.trace("fsm::has_output() {} stable index: {} last index: {}",
        _tag, _log.stable_idx(), _log.last_idx());

    auto diff = _log.last_idx() - _log.stable_idx();

    return diff > index_t{0} || !_messages.empty() || !_observed.is_equal(*this) || _output.max_read_id_with_quorum
        || (is_leader() && leader_state().last_read_id_changed) || _output.snp || !_output.snps_to_drop.empty()
        || _output.state_changed;
}

fsm_output fsm::get_output() {
    auto diff = _log.last_idx() - _log.stable_idx();

    if (is_leader()) {
        // send delayed read quorum requests if any
        if (leader_state().last_read_id_changed) {
            broadcast_read_quorum(leader_state().last_read_id);
            leader_state().last_read_id_changed = false;
        }
        // replicate accumulated entries
        if (diff) {
            replicate();
        }
    }

    fsm_output output = std::exchange(_output, fsm_output{});

    if (diff.value() > 0) {
        output.log_entries.reserve(diff.value());

        for (auto i = _log.stable_idx() + index_t{1}; i <= _log.last_idx(); i++) {
            // Copy before saving to storage to prevent races with log updates,
            // e.g. truncation of the log.
            // TODO: avoid copies by making sure log truncate is
            // copy-on-write.
            output.log_entries.emplace_back(_log[i.value()]);
        }
    }

    if (_observed._current_term != _current_term || _observed._voted_for != _voted_for) {
        output.term_and_vote = {_current_term, _voted_for};
    }

    // Report the entries that became committed: their ids only, the
    // entries themselves stay in the log.
    // Observer commit index may be smaller than snapshot index
    // in which case we should not report entries belonging
    // to a snapshot.
    auto observed_ci =  std::max(_observed._commit_idx, _log.get_snapshot().idx);
    if (observed_ci < _commit_idx) {
        auto& committed = output.committed;
        for (auto idx = observed_ci + index_t{1}; idx <= _commit_idx; ++idx) {
            const auto& entry = _log[idx.value()];
            committed.ids.append(idx, entry->term);
            if (const auto* cfg = std::get_if<configuration>(&entry->data); cfg && !cfg->is_joint()) {
                committed.non_joint_conf_committed = true;
            }
        }
    }

    // Get a snapshot of all unsent messages.
    // Do it after populating the log_entries array
    // to not lose messages in case the population throws
    std::swap(output.messages, _messages);

    // Get status of leadership transfer (if any)
    output.abort_leadership_transfer = std::exchange(_abort_leadership_transfer, false);

    // Fill server_address_set corresponding to the configuration from
    // the rpc point of view.
    //
    // Effective rpc configuration changes when one of the following applies:
    // * `last_conf_idx()` could have changed or
    // * A new configuration entry may be overwritten by application of two
    //   snapshots with different configurations following each other.
    // * Leader overwrites a follower's log.
    if (_observed._last_conf_idx != _log.last_conf_idx() ||
            (_observed._current_term != _log.last_term() &&
             _observed._last_term != _log.last_term())) {
        configuration last_log_conf = _log.get_configuration();
        last_log_conf.current.merge(last_log_conf.previous);
        output.configuration = last_log_conf.current;
    }

    // Advance the observed state.
    _observed.advance(*this);

    // Be careful to do that only after any use of stable_idx() in this
    // function and after any code that may throw
    if (output.log_entries.size()) {
        // We advance stable index before the entries are
        // actually persisted, because if writing to stable storage
        // will fail the FSM will be stopped and get_output() will
        // never be called again, so any new state that assumes that
        // the entries are stable will not be observed.
        advance_stable_idx(output.log_entries.back()->idx);
    }

    return output;
}

void fsm::advance_stable_idx(index_t idx) {
    index_t prev_stable_idx = _log.stable_idx();
    _log.stable_to(idx);
    logger.trace("advance_stable_idx[{}]: prev_stable_idx={}, idx={}", _tag, prev_stable_idx, idx);
    if (is_leader()) {
        auto leader_progress = leader_state().tracker.find(_my_id);
        if (leader_progress) {
            // If this server is leader and is part of the current
            // configuration, update it's progress and optionally
            // commit new entries.
            leader_progress->accepted(idx);
            maybe_commit();
        }
    }
}

void fsm::maybe_commit() {

    index_t new_commit_idx = leader_state().tracker.committed(_commit_idx);

    if (new_commit_idx <= _commit_idx) {
        return;
    }
    bool committed_conf_change = _commit_idx < _log.last_conf_idx() &&
        new_commit_idx >= _log.last_conf_idx();

    if (_log[new_commit_idx.value()]->term != _current_term) {

        // 3.6.2 Committing entries from previous terms
        // Raft never commits log entries from previous terms by
        // counting replicas. Only log entries from the leader’s
        // current term are committed by counting replicas; once
        // an entry from the current term has been committed in
        // this way, then all prior entries are committed
        // indirectly because of the Log Matching Property.
        logger.trace("maybe_commit[{}]: cannot commit because of term {} != {}",
            _tag, _log[new_commit_idx.value()]->term, _current_term);
        return;
    }

    // LeaseGuard deferred commit: committing this current-term entry would
    // indirectly commit all prior-term entries, including the deposed leader's
    // lease. Do not advance the commit index until that lease is more than delta
    // old, so the deposed leader can no longer serve linearizable reads from
    // stale data. The writes stay replicated and durable meanwhile; a later
    // tick retries this commit once the lease expires.
    if (defers_for_prev_term_lease() && !leader_state().lease_wait_done) {
        auto& counted_until = leader_state().lease_wait_counted_until;
        const auto now = _config.leaseguard->clock.monotonic_now();
        if (counted_until) {
            _stats.lease_wait_time += now - *counted_until;
        }
        if (prev_term_lease_expired()) {
            leader_state().lease_wait_done = true;
        } else {
            if (!counted_until) {
                _stats.lease_waits++;
            }
            counted_until = now;
            logger.trace("maybe_commit[{}]: deferring commit to {}, deposed leader's lease "
                "not yet expired", _tag, new_commit_idx);
            return;
        }
    }

    logger.trace("maybe_commit[{}]: commit {}", _tag, new_commit_idx);

    _commit_idx = new_commit_idx;
    // We have a quorum of servers with match_idx greater than the
    // current commit index. Commit && apply more entries.
    _sm_events.signal();

    if (committed_conf_change) {
        logger.trace("maybe_commit[{}]: committed conf change at idx {} (config: {})", _tag, _log.last_conf_idx(), _log.get_configuration());
        if (_log.get_configuration().is_joint()) {
            // 4.3. Arbitrary configuration changes using joint consensus
            //
            // Once the joint consensus has been committed, the
            // system then transitions to the new configuration.
            configuration cfg(_log.get_configuration());
            cfg.leave_joint();
            logger.trace("[{}] appending non-joint config entry at {}: {}", _tag, _log.next_idx(), cfg);
            // LeaseGuard: stamp it like any other entry we create (add_entry()
            // does the same). An unstamped entry would silently drop our lease
            // once it becomes the newest committed entry, and would force the
            // next leader onto the conservative full-delta wait.
            _log.emplace_back(seastar::make_lw_shared<log_entry>(
                    {_current_term, _log.next_idx(), std::move(cfg), lease_time_now()}));
            leader_state().tracker.set_configuration(_log.get_configuration(), _log.last_idx());
            // Leaving joint configuration may commit more entries
            // even if we had no new acks. Imagine the cluster is
            // in joint configuration {{A, B}, {A, B, C, D, E}}.
            // The leader's view of stable indexes is:
            //
            // Server  Match Index
            // A       5
            // B       5
            // C       6
            // D       7
            // E       8
            //
            // The commit index would be 5 if we use joint
            // configuration, and 6 if we assume we left it. Let
            // it happen without an extra FSM step.
            maybe_commit();
        } else {
            auto lp = leader_state().tracker.find(_my_id);
            if (lp == nullptr || !lp->can_vote) {
                logger.trace("maybe_commit[{}]: stepping down as leader", _tag);
                // 4.2.2 Removing the current leader
                //
                // The leader temporarily manages a configuration
                // in which it is not a member.
                //
                // A leader that is removed from the configuration
                // steps down once the C_new entry is committed.
                //
                // If the leader stepped down before this point,
                // it might still time out and become leader
                // again, delaying progress.
                transfer_leadership();
            }
        }
        if (is_leader() && leader_state().last_read_id != leader_state().max_read_id_with_quorum) {
            // Since after reconfiguration the quorum will be calculated based on a new config
            // old reads may never get the quorum. Think about reconfiguration from {A, B, C} to
            // {A, D, E}. Since D, E never got read_quorum request they will never reply, so the
            // read will be stuck at least till leader tick. Re-broadcast last request here to expedite
            // its completion
            broadcast_read_quorum(leader_state().last_read_id);
        }
    }
}

// Safety margin on the elapsed-time deferred-commit wait below, as a divisor of
// delta: we wait delta + delta/8 (12.5%) of monotonic time instead of delta.
//
// It covers the rate error of the monotonic clock, which bounded_clock requires
// to be an NTP-undisciplined source (CLOCK_MONOTONIC_RAW): raw oscillator plus
// boot calibration, on the order of 100-200ppm. 12.5% is therefore ~100x
// headroom. It is only ever paid when the wall clock is unusable, so there is no
// reason to trim it closer.
static constexpr int mono_wait_margin_div = 8;

bool fsm::prev_term_lease_expired() {
    const auto delta = _config.leaseguard->delta;
    auto& state = leader_state();

    // Elapsed-time path. Every prior-term entry was created before our election
    // (a deposed leader cannot commit or renew afterwards: that needs a quorum,
    // and the quorum that elected us is in a higher term), and the deposed leader
    // measures its own lease against its own bounded clock, so it stops serving
    // by delta after that entry was created. Waiting delta of physical time since
    // the election is therefore sufficient.
    //
    // Crucially this needs no synchronized clock, only elapsed time, so it always
    // eventually fires. That is what keeps a leader with an unusable clock making
    // progress -- without it such a leader can commit nothing, and since its
    // commit index then stays on a prior-term entry, start_read_barrier() fails
    // its current-term check too and the group serves neither reads nor writes.
    if (_config.leaseguard->clock.monotonic_now() - state.lease_wait_mono_start
            >= delta + delta / mono_wait_margin_div) {
        return true;
    }
    // With leases disabled the elapsed-time path is the only one: the clock is
    // not expected to be synchronized.
    if (!leaseguard_enabled()) {
        return false;
    }

    const auto now = _config.leaseguard->clock.interval_now();
    if (!now) {
        // The clock is unsynchronized, so we cannot bound absolute time and the
        // sharper tests below are unavailable. Defer; the elapsed-time path above
        // will discharge this shortly after delta has passed since the election.
        return false;
    }
    // Record the first available clock reading since becoming leader. Every
    // prior-term entry was created before the election, so this is a safe upper
    // bound on their age when the deposed leader's own entry is unavailable.
    if (!state.lease_wait_start) {
        state.lease_wait_start = now;
    }
    // Prefer the deposed leader's own recorded interval when its entry is still
    // present in the in-memory log (above the snapshot); this lets us commit as
    // soon as that specific entry is more than delta old.
    const auto prev_idx = state.last_prev_term_idx;
    if (prev_idx > _log.get_snapshot().idx) {
        const auto& lease_entry = *_log[prev_idx.value()];
        if (lease_entry.lease_time) {
            return lease_entry.lease_time->older_than(delta, *now);
        }
    }
    // The deposed leader's entry is folded into a snapshot, the log was empty at
    // election, or the entry carries no interval of its own. Fall back to
    // waiting a full delta since we became leader.
    return state.lease_wait_start->older_than(delta, *now);
}

bool fsm::can_serve_lease_read() {
    if (!leaseguard_enabled()) {
        return false;
    }
    // The committed entry must be present in the in-memory log (not folded into
    // a snapshot) for its recorded interval to be available.
    if (_commit_idx <= _log.get_snapshot().idx) {
        return false;
    }
    const auto now = _config.leaseguard->clock.interval_now();
    if (!now) {
        return false;
    }
    const auto& entry = *_log[_commit_idx.value()];
    return entry.lease_time && entry.lease_time->younger_than(_config.leaseguard->delta, *now);
}

// How long our clock must stay unusable before we hand leadership away, as a
// multiple of delta. Long enough that a brief unsync -- a chrony restart, a
// resync -- does not move leadership, since the transfer is not free: the
// successor inherits our unstamped entries and must itself wait out a delta
// before it can commit. Short enough that a real outage is not paid for
// indefinitely.
static constexpr int clock_stepdown_delta_multiple = 2;

// A failed transfer blocks the group's writes for up to ELECTION_TIMEOUT. Waiting
// this long before the next attempt keeps the writes blocked at most 1/6 of the time
// while a target keeps failing.
static constexpr logical_clock::duration transfer_retry_backoff = 5 * ELECTION_TIMEOUT;

void fsm::sample_clock() {
    if (!leaseguard_enabled()) {
        return;
    }
    _clock_ok = _config.leaseguard->clock.interval_now().has_value();
    if (_clock_ok) {
        // Usable again: cancel any wait in progress. A clock that flaps in and
        // out therefore never accumulates enough time to move leadership, which
        // is what we want -- each transfer costs the group a delta.
        _clock_unusable_since.reset();
    } else if (!_clock_unusable_since) {
        _clock_unusable_since = _config.leaseguard->clock.monotonic_now();
    }
}

bool fsm::clock_lost() const {
    return _clock_unusable_since
            && _config.leaseguard->clock.monotonic_now() - *_clock_unusable_since
                    >= _config.leaseguard->delta * clock_stepdown_delta_multiple;
}

size_t fsm::priority_of(server_id id) const {
    const auto& list = _config.priority_members;
    return std::ranges::find(list, id) - list.begin();
}

template <typename Pred>
const follower_progress* fsm::best_leader(Pred pred) const {
    // A working clock comes first, since without one a leader holds no lease; then
    // the priority list. With leases off nobody reports a working clock, so only the
    // list counts.
    const auto rank = [&] (const follower_progress& p) {
        return std::pair(!p.clock_ok, priority_of(p.id));
    };
    const follower_progress* best = nullptr;
    for (const auto& [id, p] : leader_state().tracker) {
        if (id != _my_id && p.can_vote && pred(p) && (!best || rank(p) < rank(*best))) {
            best = &p;
        }
    }
    return best;
}

std::optional<fsm::handover> fsm::handover_target() const {
    const auto& state = leader_state();
    const auto* me = state.tracker.find(_my_id);
    if (configuration::voter_count(get_configuration().current) == 1 && me && me->can_vote) {
        return std::nullopt;
    }
    const auto can_lead = [&] (const follower_progress& p) {
        return (!leaseguard_enabled() || p.clock_ok) && _failure_detector.is_alive(p.id);
    };
    const auto keeps_up = [&] (const follower_progress& p) {
        return p.match_idx >= state.last_idx_at_prev_tick;
    };

    if (clock_lost()) {
        if (const auto* p = best_leader([&] (const follower_progress& f) {
                return can_lead(f) && keeps_up(f);
            })) {
            return handover{p->id, "our clock is lost"};
        }
        return std::nullopt;
    }

    const auto my_priority = priority_of(_my_id);
    const auto* p = best_leader([&] (const follower_progress& f) {
        return priority_of(f.id) < my_priority && can_lead(f);
    });
    // If the best target is behind, we wait for it rather than hand over to a worse one.
    if (!p || !keeps_up(*p)) {
        return std::nullopt;
    }
    return handover{p->id, "it is ahead of us in the priority list"};
}

void fsm::maybe_transfer_leadership() {
    auto& state = leader_state();
    if (_clock.now() < state.transfer_retry_not_before) {
        return;
    }
    const auto h = handover_target();
    if (!h) {
        return;
    }
    logger.info("[{}]: transferring leadership to {}: {}", _tag, h->target, h->reason);
    state.transfer_retry_not_before = _clock.now() + ELECTION_TIMEOUT + transfer_retry_backoff;
    transfer_leadership(ELECTION_TIMEOUT, h->target);
}

void fsm::set_priority_members(std::vector<server_id> members) {
    _config.priority_members = std::move(members);
    // Act on the new list now rather than on the next tick.
    if (is_leader() && !leader_state().stepdown) {
        maybe_transfer_leadership();
    }
}

void fsm::decline_leadership() {
    _declines_leadership = true;
    if (is_candidate()) {
        become_follower(server_id{});
    }
}

void fsm::tick_leader() {
    if (election_elapsed() >= ELECTION_TIMEOUT) {
        // 6.2 Routing requests to the leader
        // A leader in Raft steps down if an election timeout
        // elapses without a successful round of heartbeats to a majority
        // of its cluster; this allows clients to retry their requests
        // with another server.
        // The countdown restarts, so that the server waits a full election
        // timeout like the others instead of campaigning again right away.
        _last_election_time = _clock.now();
        return become_follower(server_id{});
    }

    auto& state = leader_state();
    auto active = state.tracker.get_activity_tracker();
    active(_my_id); // +1 for self
    for (auto& [id, progress] : state.tracker) {
        if (progress.id != _my_id) {
            if (_failure_detector.is_alive(progress.id)) {
                active(progress.id);
            }
            switch(progress.state) {
            case follower_progress::state::PROBE:
                // allow one probe to be resent per follower per time tick
                progress.probe_sent = false;
                break;
            case follower_progress::state::PIPELINE:
                if (progress.in_flight == follower_progress::max_in_flight) {
                    progress.in_flight--; // allow one more packet to be sent
                }
                break;
            case follower_progress::state::SNAPSHOT:
                continue;
            }
            if (progress.log_full) {
                // Probe on every tick: an append_reply is the only thing that
                // refreshes the flag, and a follower caught up on both match_idx
                // and commit_idx has nothing else to send one for.
                send_throttled_heartbeat(progress);
                continue;
            }
            if (progress.match_idx < _log.last_idx() || progress.commit_idx < _commit_idx) {
                logger.trace("tick[{}]: replicate to {} because match={} < last_idx={} || "
                    "follower commit_idx={} < commit_idx={}",
                    _tag, progress.id, progress.match_idx, _log.last_idx(),
                    progress.commit_idx, _commit_idx);

                replicate_to(progress, true);
            }
        }
    }
    if (state.last_read_id != state.max_read_id_with_quorum) {
        // Re-send last read barrier to ensure forward progress in the face of packet loss
        broadcast_read_quorum(state.last_read_id);
    }
    if (active) {
        // Advance last election time if we heard from
        // the quorum during this tick.
        _last_election_time = _clock.now();
    }

    if (state.stepdown) {
        logger.trace("tick[{}]: stepdown is active", _tag);
        auto me = leader_state().tracker.find(_my_id);
        if (me == nullptr || !me->can_vote) {
            logger.trace("tick[{}]: not aborting stepdown because we have been removed from the configuration", _tag);
            // Do not abort stepdown if not part of the current
            // config or non voting member since the node cannot
            // be a leader any longer
        } else if (*state.stepdown <= _clock.now()) {
            logger.trace("tick[{}]: cancel stepdown", _tag);
            // Cancel stepdown (only if the leader is part of the cluster)
            leader_state().log_limiter_semaphore->signal(_config.max_log_size);
            state.stepdown.reset();
            state.timeout_now_sent.reset();
            state.leadership_transfer_target.reset();
            _abort_leadership_transfer = true;
            _sm_events.signal(); // signal to handle aborting of leadership transfer
        } else if (state.timeout_now_sent) {
            logger.trace("tick[{}]: resend timeout_now", _tag);
            // resend timeout now in case it was lost
            send_to(*state.timeout_now_sent, timeout_now{_current_term});
        }
    }

    // LeaseGuard: while a deposed leader's lease may still be valid we defer
    // committing. Retry now that physical time has advanced; once the lease has
    // expired this commits the pending, already-replicated entries without
    // needing any new messages from followers.
    //
    // An unsynchronized clock delays this but does not block it: the
    // elapsed-time path in prev_term_lease_expired() discharges the wait a little
    // over delta after the election. So a clock failure is never a reason to give
    // up leadership for liveness -- we make progress either way.
    if (defers_for_prev_term_lease() && !leader_state().lease_wait_done) {
        auto& state = leader_state();
        if (leaseguard_enabled() && !_clock_ok && !state.clock_unavailable_warned) {
            state.clock_unavailable_warned = true;
            logger.warn("[{}]: LeaseGuard clock is unsynchronized while a commit is deferred. "
                "Commits proceed once delta has elapsed since this node was elected, and reads "
                "fall back to quorum barriers until the clock recovers.", _tag);
        }
        maybe_commit();
        // maybe_commit() may have stepped us down (committing a C_new that
        // removes this node calls transfer_leadership()), destroying the leader
        // state `state` refers to. Nothing below may run then.
        if (!is_leader()) {
            return;
        }
    }

    // Hand the leadership over to a priority member ahead of us, or, with
    // LeaseGuard, to a replica whose clock works when ours is lost: with no clock
    // we serve no local reads, stamp no entries and renew nothing, so the group
    // silently pays a quorum round-trip on every read for as long as the outage
    // lasts, and nothing but the clock returning fixes it. Before the renewal
    // block below, which correctly refuses to append once stepdown is set.
    if (!leader_state().stepdown) {
        maybe_transfer_leadership();
        if (!is_leader()) {
            return;
        }
    }
    leader_state().last_idx_at_prev_tick = _log.last_idx();

    // LeaseGuard automatic lease extension (arXiv:2512.15659 "Raft Leases Done
    // Right", Section 5.1). A lease is only refreshed by committing entries, so
    // under a read-only workload the newest committed entry would age past delta
    // and every read would fall back to a quorum barrier. While reads are
    // flowing, proactively commit a no-op that keeps can_serve_lease_read() true.
    // The no-op is an ordinary lease-stamped entry, so safety is unchanged (a
    // future leader defers commit for it like any other prior-term entry) and the
    // "log is the lease" gray-failure protection is preserved: a leader that
    // cannot replicate cannot renew.
    //
    // Renewal both EXTENDS a lease that is about to expire and RE-ESTABLISHES one
    // that has already lapsed (Section 5.1: the leader writes a no-op "whenever
    // needed to serve a read"). Re-establishing matters because a leader can end
    // up leaseless with no write traffic to fix it: right after a failover (the
    // dummy entry is stamped at election time but only commits once the deposed
    // lease expires), after a snapshot moves the commit index, after a clock
    // outage spanning delta, or when the newest committed entry carries no
    // interval at all. Without this, a read-only workload would fall back to a
    // quorum barrier for every read, permanently.
    //
    // Renewal is still gated to avoid destabilizing a cluster under stress: only
    // when the log is fully committed (nothing in flight), so at most one renewal
    // no-op is outstanding and a leader that cannot commit (partitioned or
    // churning under failovers) does not pile up no-ops -- which would grow the
    // log without bound and can livelock the group. `read_since_renewal` means an
    // idle group appends nothing.
    //
    // A leader that is stepping down must not append at all (3.10), and
    // add_entry() enforces that by throwing not_a_leader, which would escape
    // tick(). Note this is not covered by the is_leader() check above: stepdown
    // is a state of a node that is still the leader, and it can be entered
    // either by the maybe_commit() above or by an earlier leadership transfer.
    if (leaseguard_enabled() && leader_state().lease_wait_done && leader_state().read_since_renewal
            && !leader_state().stepdown && _commit_idx == _log.last_idx()) {
        if (auto now = _config.leaseguard->clock.interval_now()) {
            const auto delta = _config.leaseguard->delta;
            // The newest committed entry, when it is still in the in-memory log.
            // Once it has been folded into a snapshot its interval is gone, which
            // is indistinguishable from holding no lease -- and note this is a
            // state a read-only workload cannot leave on its own, since only a new
            // entry can restore a lease. So treat it like an unstamped entry and
            // renew. (The bounds check also keeps _log[] indexing in range.)
            const log_entry* newest = _commit_idx > _log.get_snapshot().idx
                    ? &*_log[_commit_idx.value()] : nullptr;
            // Renew once the newest committed entry is past half the lease
            // duration -- early enough that a still-valid lease stays valid
            // across the replication + commit round-trip, and late enough that a
            // steady read stream costs at most one no-op per delta/2. An entry
            // with no recorded interval gives us no lease at all, so renew
            // immediately.
            if (!newest || !newest->lease_time || newest->lease_time->older_than(delta / 2, *now)) {
                logger.trace("tick[{}]: LeaseGuard renewing lease with a no-op at idx {}",
                    _tag, _log.next_idx());
                add_entry(log_entry::dummy());
                leader_state().read_since_renewal = false;
            }
        }
    }
}

void fsm::tick() {
    _clock.advance();

    // Refresh the clock-health bit we report to the leader. Here rather than in
    // the reply path so that append_entries costs no clock read; see _clock_ok.
    sample_clock();
    if (leaseguard_enabled() && !_clock_ok) {
        _stats.lease_clock_unusable_ticks++;
    }

    auto has_stable_leader = [this]() {
        // A leader that is not voting member of a current configuration
        // has likely have stepped down.  Since the failure
        // detector may still report the leader node as alive and
        // healthy, we must not apply the stable leader rule
        // in this case.
        const configuration& conf = _log.get_configuration();
        return current_leader() && conf.can_vote(current_leader()) &&
            _failure_detector.is_alive(current_leader());
    };

    if (is_leader()) {
        tick_leader();
    } else if (has_stable_leader()) {
        // Ensure the follower doesn't disrupt a valid leader
        // simply because there were no AppendEntries RPCs recently.
        _last_election_time = _clock.now();
    } else if (election_elapsed() == logical_clock::duration{1}) {
        // The countdown starts now, so the slot is drawn from the current priority list
        // and the current liveness of the preferred leader.
        reset_election_timeout();
    } else if (is_past_election_timeout()) {
        logger.trace("tick[{}]: becoming a candidate at term {}, last election: {}, now: {}", _tag,
            _current_term, _last_election_time, _clock.now());
        become_candidate(_config.enable_prevoting);
    }

    if (is_follower() && !current_leader() && _ping_leader) {
        send_ping_messages();
    }
}

bool fsm::report_log_full() {
    const bool log_full = log_is_full();
    if (log_full != _log_full_reported) {
        _log_full_reported = log_full;
        if (log_full) {
            logger.log(log_level::warn, _log_full_rate_limit,
                    "[{}]: in-memory log has no room for the next entry ({} bytes, usage {}, "
                    "limit {}), refusing further entries from the leader until a snapshot "
                    "shrinks it. Committed entries above the snapshot: {}.",
                    _tag, _refused_entry_size, _log.memory_usage(), _config.max_follower_log_size,
                    _commit_idx - _log.get_snapshot().idx);
        } else {
            logger.log(log_level::info, _log_has_room_rate_limit,
                    "[{}]: in-memory log usage is back to {} bytes, accepting entries again",
                    _tag, _log.memory_usage());
        }
    }
    return log_full;
}

void fsm::append_entries(server_id from, append_request&& request) {
    logger.trace("append_entries[{}] received ct={}, prev idx={} prev term={} commit idx={}, idx={} num entries={}",
            _tag, request.current_term, request.prev_log_idx, request.prev_log_term,
            request.leader_commit_idx, request.entries.size() ? request.entries[0]->idx : index_t(0), request.entries.size());

    SCYLLA_ASSERT(is_follower());

    // Ensure log matching property, even if we append no entries.
    // 3.5
    // Until the leader has discovered where it and the
    // follower’s logs match, the leader can send
    // AppendEntries with no entries (like heartbeats) to save
    // bandwidth.
    auto [match, term] = _log.match_term(request.prev_log_idx, request.prev_log_term);
    if (!match) {
        logger.trace("append_entries[{}]: no matching term at position {}: expected {}, found {}",
                _tag, request.prev_log_idx, request.prev_log_term, term);
        // Reply false if log doesn't contain an entry at
        // prevLogIndex whose term matches prevLogTerm (§5.3).
        //
        // A reject carries log_full = false. It tells the leader its picture of
        // our log is wrong, and we want what it sends next: the entries that
        // overwrite our tail. truncate_uncommitted() is the only way an
        // uncommitted entry leaves our log - we can neither apply nor snapshot
        // it - so the leader has to stay free to send them, for as long as it
        // matters: we report full only while our applier is behind, which is
        // when a divergence is beyond snapshotting too.
        send_to(from, append_reply{_current_term, _commit_idx,
                append_reply::rejected{request.prev_log_idx, _log.last_idx()}, _clock_ok,
                /* log_full = */ false});
        return;
    }

    // Learn what this request says is committed, so that can_shrink_log() below
    // decides against it. Safe for the same reason the call after the append is:
    // everything up to prev_log_idx matched by term, so by the log matching
    // property it is identical to the leader's log, and it is at or below
    // leader_commit_idx. It is a subset of that call, since last_new_idx is at
    // or above prev_log_idx.
    advance_commit_idx(std::min(request.leader_commit_idx, request.prev_log_idx));

    // Refusing entries is only safe if our log shrinks on its own. The applier
    // fiber takes a snapshot whenever log_is_full() and it has applied past the
    // snapshot index, and it can only apply committed entries. If nothing is
    // committed beyond the snapshot we cannot shrink, and refusing would
    // deadlock the group: the leader needs us to accept entries in order to
    // commit anything at all, in particular the dummy entry it appends on
    // election, without which maybe_commit() does not advance the commit index
    // at all. The dummy needs this even though it is zero-sized: it sits above
    // the entries we are refusing, and the log stays contiguous, so it arrives
    // only once they do.
    //
    // This is the same condition log_is_full() reports to the leader, so that
    // what we tell it agrees with what we actually do.
    const bool can_shrink = can_shrink_log();

    // If there are no entries it means that the leader wants
    // to ensure forward progress. Reply with the last index
    // that matches.
    index_t last_new_idx = request.prev_log_idx;

    if (!request.entries.empty()) {
        const auto appended = _log.maybe_append(std::move(request.entries),
                _config.max_follower_log_size, !can_shrink);
        if (appended.last_new_idx != index_t{0}) {
            last_new_idx = appended.last_new_idx;
        }
        _refused_entry_size = appended.refused_size;
    }

    // Do not advance commit index further than last_new_idx, or we could incorrectly
    // mark outdated entries as committed (see #9965).
    advance_commit_idx(std::min(request.leader_commit_idx, last_new_idx));

    // Reported after the append, so that it reflects the state the leader will
    // be looking at when it decides whether to keep replicating to us.
    const bool log_full = report_log_full();
    send_to(from, append_reply{_current_term, _commit_idx,
            append_reply::accepted{last_new_idx}, _clock_ok, log_full});
}

void fsm::append_entries_reply(server_id from, append_reply&& reply) {
    SCYLLA_ASSERT(is_leader());

    follower_progress* opt_progress = leader_state().tracker.find(from);
    if (opt_progress == nullptr) {
        // A message from a follower removed from the
        // configuration.
        return;
    }
    follower_progress& progress = *opt_progress;

    // Track whether this replica could hold a lease, so that if our own clock
    // fails we know whether handing leadership over would restore lease reads.
    // Recorded for rejected replies too: a follower that is behind may well
    // catch up, and its clock health is unrelated to log matching.
    progress.clock_ok = reply.clock_ok;

    // Record this above the early returns below: the flag gates can_send_to(),
    // so it has to be current both while the follower is full and once it has
    // room again. The "looking for a leader" ping below reads it through
    // replicate_to().
    //
    // A rejected reply carries false (see append_entries()), so a follower
    // telling us our picture of its log is wrong also un-throttles us. The
    // retry may be the entry that truncates its uncommitted tail and frees it.
    // This runs above the is_stray_reject() check, so a stray reject
    // un-throttles us as well, at the cost of one discarded batch; the next
    // accepted reply re-establishes the flag.
    //
    // next_idx stays where it is. While throttled we send only the entry-less
    // heartbeat, which append_entries() answers with accepted{prev_log_idx} -
    // the follower confirms the index we asked about - so its real tail has to
    // come from the follower: the gap makes it reject, and rejected.last_idx
    // carries that tail. An index taken from whichever reply arrived last can
    // be behind it, since replies are one-way and so lost and reordered.
    progress.log_full = reply.log_full;

    if (progress.state == follower_progress::state::PIPELINE) {
        if (progress.in_flight) {
            // in_flight is not precise, so do not let it underflow
            progress.in_flight--;
        }
    }

    if (progress.state == follower_progress::state::SNAPSHOT) {
        logger.trace("append_entries_reply[{}->{}]: ignored in snapshot state", _tag, from);
        return;
    }

    progress.commit_idx = std::max(progress.commit_idx, reply.commit_idx);

    if (std::holds_alternative<append_reply::accepted>(reply.result)) {
        // accepted
        index_t last_idx = std::get<append_reply::accepted>(reply.result).last_new_idx;

        logger.trace("append_entries_reply[{}->{}]: accepted match={} last index={}",
            _tag, from, progress.match_idx, last_idx);

        progress.accepted(last_idx);
        // This member may have been the last one without some entries.
        drop_replicated_entries();

        progress.become_pipeline();

        // If a leader is stepping down, transfer the leadership
        // to a first voting node that has fully replicated log,
        // If a transfer target was selected, only accept that node.
        if (leader_state().stepdown && !leader_state().timeout_now_sent &&
                progress.can_vote && progress.match_idx == _log.last_idx() &&
                (!leader_state().leadership_transfer_target || *leader_state().leadership_transfer_target == progress.id)) {
            send_timeout_now(progress.id);
            // We may have resigned leadership if a stepdown process completed
            // while the leader is no longer part of the configuration.
            if (!is_leader()) {
                return;
            }
        }

        // check if any new entry can be committed
        maybe_commit();

        // The call to maybe_commit() may initiate and immediately complete stepdown process
        // so the comment above the provios is_leader() check applies here too. 
        if (!is_leader()) {
            return;
        }
    } else {
        // rejected
        append_reply::rejected rejected = std::get<append_reply::rejected>(reply.result);

        logger.trace("append_entries_reply[{}->{}]: rejected match={} index={}",
            _tag, from, progress.match_idx, rejected.non_matching_idx);

        // If non_matching_idx and last_idx are zero it means that a follower is looking for a leader
        // as such message cannot be a result of real mismatch.
        // Send an empty append message to notify it that we are the leader
        if (rejected.non_matching_idx == index_t{0} && rejected.last_idx == index_t{0}) {
            logger.trace("append_entries_reply[{}->{}]: send empty append message", _tag, from);
            replicate_to(progress, true);
            return;
        }

        // check reply validity
        if (progress.is_stray_reject(rejected)) {
            logger.trace("append_entries_reply[{}->{}]: drop stray append reject", _tag, from);
            return;
        }

        // is_stray_reject may return a false negative so even if the check above passes,
        // we may still be dealing with a stray reject. That's fine though; it is always safe
        // to rollback next_idx on a reject and in fact that's what the Raft spec (TLA+) does.
        // Detecting stray rejects is an optimization that should rarely even be needed.

        // Start re-sending from the non matching index, or from
        // the last index in the follower's log.
        // FIXME: make it more efficient
        progress.next_idx = std::min(rejected.non_matching_idx, rejected.last_idx + index_t{1});

        progress.become_probe();

        // By `is_stray_reject(rejected) == false` we know that `rejected.non_matching_idx > progress.match_idx`
        // and `rejected.last_idx + 1 > progress.match_idx`. By the assignment to `progress.next_idx` above, we get:
        SCYLLA_ASSERT(progress.next_idx > progress.match_idx);
    }

    // We may have just applied a configuration that removes this
    // follower, so re-track it.
    opt_progress = leader_state().tracker.find(from);
    if (opt_progress != nullptr) {
        logger.trace("append_entries_reply[{}->{}]: next_idx={}, match_idx={}",
            _tag, from, opt_progress->next_idx, opt_progress->match_idx);

        replicate_to(*opt_progress, false);
    }
}

void fsm::request_vote(server_id from, vote_request&& request) {

    // We can cast a vote in any state. If the candidate's term is
    // lower than ours, we ignore the request. Otherwise we first
    // update our current term and convert to a follower.
    SCYLLA_ASSERT(request.is_prevote || _current_term == request.current_term);

    bool can_vote =
        // We can vote if this is a repeat of a vote we've already cast...
        _voted_for == from ||
        // ...we haven't voted and we don't think there's a leader yet in this term...
        (_voted_for == server_id{} && current_leader() == server_id{}) ||
        // ...this is prevote for a future term...
        // (we will get here if the node does not know any leader yet and already
        //  voted for some other node, but now it get even newer prevote request)
        (request.is_prevote && request.current_term > _current_term);

    // ...and we believe the candidate is up to date.
    if (can_vote && _log.is_up_to_date(request.last_log_idx, request.last_log_term)) {

        logger.trace("{} [term: {}, index: {}, last log term: {}, voted_for: {}] "
            "voted for {} [log_term: {}, log_index: {}]",
            _tag, _current_term, _log.last_idx(), _log.last_term(), _voted_for,
            from, request.last_log_term, request.last_log_idx);
        if (!request.is_prevote) { // Only record real votes
            // If a server grants a vote, it must reset its election
            // timer. See Raft Summary.
            _last_election_time = _clock.now();
            _voted_for = from;
        }
        // The term in the original message and current local term are the
        // same in the case of regular votes, but different for pre-votes.
        //
        // When responding to {Pre,}Vote messages we include the term
        // from the message, not the local term. To see why, consider the
        // case where a single node was previously partitioned away and
        // its local term is now out of date. If we include the local term
        // (recall that for pre-votes we don't update the local term), the
        // (pre-)campaigning node on the other end will proceed to ignore
        // the message (it ignores all out of date messages).
        send_to(from, vote_reply{request.current_term, true, request.is_prevote});
    } else {
        // If a vote is not granted, this server is a potential
        // viable candidate, so it should not reset its election
        // timer, to avoid election disruption by non-viable
        // candidates.
        logger.trace("{} [term: {}, index: {}, log_term: {}, voted_for: {}] "
            "rejected vote for {} [current_term: {}, log_term: {}, log_index: {}, is_prevote: {}]",
            _tag, _current_term, _log.last_idx(), _log.last_term(), _voted_for,
            from, request.current_term, request.last_log_term, request.last_log_idx, request.is_prevote);

        send_to(from, vote_reply{_current_term, false, request.is_prevote});
    }
}

void fsm::request_vote_reply(server_id from, vote_reply&& reply) {
    SCYLLA_ASSERT(is_candidate());

    logger.trace("request_vote_reply[{}] received a {} vote from {}", _tag, reply.vote_granted ? "yes" : "no", from);

    auto& state = std::get<candidate>(_state);
    // Should not register a reply to prevote as a real vote
    if (state.is_prevote != reply.is_prevote) {
        logger.trace("request_vote_reply[{}] ignoring prevote from {} as state is vote", _tag, from);
        return;
    }
    state.votes.register_vote(from, reply.vote_granted);

    switch (state.votes.tally_votes()) {
    case vote_result::UNKNOWN:
        break;
    case vote_result::WON:
        if (state.is_prevote) {
            logger.trace("request_vote_reply[{}] won prevote", _tag);
            become_candidate(false);
        } else {
            logger.trace("request_vote_reply[{}] won vote", _tag);
            become_leader();
        }
        break;
    case vote_result::LOST:
        become_follower(server_id{});
        break;
    }
}

void fsm::maybe_resend_vote_request(server_id to) {
    if (auto& state = candidate_state(); !state.votes.has_responded(to)) {
        logger.trace("{} [term: {}] re-sending vote request to {} after receiving a ping_leader request",
                _tag, _current_term, to);
        send_to(to, vote_request{_current_term, _log.last_idx(), _log.last_term(),
                state.is_prevote, false});
    }
}

void fsm::replicate_to(follower_progress& progress, bool allow_empty) {

    logger.trace("replicate_to[{}->{}]: called next={} match={}",
        _tag, progress.id, progress.next_idx, progress.match_idx);

    while (progress.can_send_to()) {
        index_t next_idx = progress.next_idx;
        if (progress.next_idx > _log.last_idx()) {
            next_idx = index_t(0);
            logger.trace("replicate_to[{}->{}]: next past last next={} stable={}, empty={}",
                    _tag, progress.id, progress.next_idx, _log.last_idx(), allow_empty);
            if (!allow_empty) {
                // Send out only persisted entries.
                return;
            }
        }

        allow_empty = false; // allow only one empty message

        // A log containing a snapshot, a few trailing entries and
        // a few new entries may look like this:
        // E - log entry
        // S_idx - snapshot index
        // E_i1 E_i2 E_i3 Ei_4 E_i5 E_i6
        //      ^
        //      S_idx = i2
        // If the follower's next_idx is i1 we need to
        // enter snapshot transfer mode even when we have
        // i1 in the log, since it is not possible to get the term of
        // the entry previous to i1 and verify that the follower's tail
        // contains no uncommitted entries.
        index_t prev_idx = progress.next_idx - index_t{1};
        std::optional<term_t> prev_term = _log.term_for(prev_idx);
        if (!prev_term) {
            const snapshot_descriptor& snapshot = _log.get_snapshot();
            // We need to transfer the snapshot before we can
            // continue syncing the log.
            progress.become_snapshot(snapshot.idx);
            send_to(progress.id, install_snapshot{_current_term, snapshot});
            logger.trace("replicate_to[{}->{}]: send snapshot next={} snapshot={}",
                    _tag, progress.id, progress.next_idx,  snapshot.idx);
            return;
        }

        append_request req = {
            .current_term = _current_term,
            .prev_log_idx = prev_idx,
            .prev_log_term = prev_term.value(),
            .leader_commit_idx = _commit_idx,
            .entries = log_entry_ptr_list()
        };

        if (next_idx) {
            size_t size = 0;
            while (next_idx <= _log.last_idx() && size < _config.append_request_threshold) {
                const auto& entry = _log[next_idx.value()];
                req.entries.push_back(entry);
                logger.trace("replicate_to[{}->{}]: send entry idx={}, term={}",
                             _tag, progress.id, entry->idx, entry->term);
                size += entry->get_size();
                next_idx++;
                if (progress.state == follower_progress::state::PROBE) {
                    break; // in PROBE mode send only one entry
                }
            }

            if (progress.state == follower_progress::state::PIPELINE) {
                progress.in_flight++;
                // Optimistically update next send index. In case
                // a message is lost there will be negative reply that
                // will re-send idx.
                progress.next_idx = next_idx;
            }
        } else {
            logger.trace("replicate_to[{}->{}]: send empty", _tag, progress.id);
        }

        send_to(progress.id, std::move(req));

        if (progress.state == follower_progress::state::PROBE) {
             progress.probe_sent = true;
        }
    }
}

void fsm::send_throttled_heartbeat(follower_progress& progress) {
    SCYLLA_ASSERT(progress.log_full);

    const index_t prev_idx = progress.next_idx - index_t{1};
    const std::optional<term_t> prev_term = _log.term_for(prev_idx);
    if (!prev_term) {
        // The follower is so far behind that the entry preceding next_idx is
        // already inside our snapshot, so we cannot verify the log matching
        // property and have to transfer the snapshot instead. replicate_to()
        // already knows how, so delegate to it.
        //
        // Clearing the flag is what lets can_send_to() through, and it is safe:
        // with term_for(prev_idx) empty, replicate_to() can only take its own
        // snapshot branch, never send entries. become_snapshot() then blocks any
        // further sending until the transfer completes, and the transfer
        // truncates the follower's log, so the flag it reported is stale anyway -
        // install_snapshot_reply() clears it for the same reason.
        logger.trace("send_throttled_heartbeat[{}->{}]: next={} is below our snapshot, transferring it",
                _tag, progress.id, progress.next_idx);
        progress.log_full = false;
        replicate_to(progress, true);
        return;
    }

    logger.trace("send_throttled_heartbeat[{}->{}]: prev idx={} commit idx={}",
            _tag, progress.id, prev_idx, _commit_idx);

    // progress.in_flight is left alone, as replicate_to() leaves it for an empty
    // request. Carrying leader_commit_idx is what matters here: it lets a
    // throttled follower commit and apply what it already has, take a snapshot
    // and free memory.
    send_to(progress.id, append_request{
        .current_term = _current_term,
        .prev_log_idx = prev_idx,
        .prev_log_term = *prev_term,
        .leader_commit_idx = _commit_idx,
        .entries = log_entry_ptr_list()
    });
}

void fsm::replicate() {
    SCYLLA_ASSERT(is_leader());
    for (auto& [id, progress] : leader_state().tracker) {
        if (progress.id != _my_id) {
            replicate_to(progress, false);
        }
    }
}

void fsm::install_snapshot_reply(server_id from, snapshot_reply&& reply) {
    follower_progress* opt_progress= leader_state().tracker.find(from);
    // The follower is removed from the configuration.
    if (opt_progress == nullptr) {
        return;
    }
    follower_progress& progress = *opt_progress;

    if (progress.state != follower_progress::state::SNAPSHOT) {
        logger.trace("install_snapshot_reply[{}]: called not in snapshot state", _tag);
        return;
    }

    // No matter if snapshot transfer failed or not move back to probe state
    progress.become_probe();

    if (reply.success) {
        // The follower applied the snapshot with no trailing entries, so its log
        // was truncated and most likely has room. Assume so and resume now; the
        // next append_reply corrects a wrong guess, at the cost of one discarded
        // request.
        progress.log_full = false;
        // If snapshot was successfully transferred start replication immediately
        replicate_to(progress, false);
    }
    // Otherwise wait for a heartbeat. Next attempt will move us to SNAPSHOT state
    // again and snapshot transfer will be attempted one more time.
}

bool fsm::apply_snapshot(snapshot_descriptor snp, size_t max_trailing_entries, size_t max_trailing_bytes, bool local) {
    logger.trace("apply_snapshot[{}]: current term: {}, term: {}, idx: {}, id: {}, local: {}",
            _tag, _current_term, snp.term, snp.idx, snp.id, local);
    // If the snapshot is locally generated, all entries up to its index must have been locally applied,
    // so in particular they must have been observed as committed.
    // Remote snapshots are only applied if we're a follower.
    SCYLLA_ASSERT((local && snp.idx <= _observed._commit_idx) || (!local && is_follower()));

    // We don't apply snapshots older than the last applied one.
    // Furthermore, for remote snapshots, we can *only* apply them if they are fresher than our commit index.
    // Applying older snapshots could result in out-of-order command application to the replicated state machine,
    // leading to serializability violations.
    const auto& current_snp = _log.get_snapshot();
    if (snp.idx <= current_snp.idx || (!local && snp.idx <= _commit_idx)) {
        logger.error("apply_snapshot[{}]: ignore outdated snapshot {}/{} current one is {}/{}, commit_idx={}",
                        _tag, snp.id, snp.idx, current_snp.id, current_snp.idx, _commit_idx);
        _output.snps_to_drop.push_back(snp.id);
        return false;
    }

    if (!local && _observed._commit_idx < _commit_idx) {
        // There are entries this server saw committed and get_output() has not
        // reported yet. Their terms live only in the log, which this snapshot
        // would truncate, and get_output() reports from above the snapshot
        // index -- so they would be skipped for good, and their waiters left
        // with commit_status_unknown for entries that did commit and whose
        // effect this very snapshot carries.
        //
        // Reject it and let the leader retry. Nothing advances the commit
        // index while the transfer is outstanding, so the retry finds the
        // output consumed: a snapshot only goes to a follower the leader
        // cannot append to, and while it is in snapshot state the leader sends
        // that follower neither entries nor a higher commit index (see
        // follower_progress::can_send_to(), tick() and
        // broadcast_read_quorum(), which carries min(match_idx, commit_idx)).
        //
        // This is not cheap. The snapshot has already been transferred by the
        // time we get here -- rejecting it throws that away and the leader
        // sends it again, so for a large snapshot the cost is a second full
        // transfer. The retry is not immediate either: it waits for a tick,
        // and takes a couple of round trips more than that, because
        // become_probe() leaves next_idx just above the snapshot index, so the
        // leader first tries appending and has to be walked back down before
        // it decides on a snapshot again. Hence the warning rather than a
        // trace: how often this fires is worth knowing, and if it fires often
        // it is worth carrying the entries through a snapshot instead of
        // turning the snapshot away.
        logger.warn("apply_snapshot[{}]: reject snapshot {}/{}, commit idx {} not reported past {}."
                        " The leader will transfer it again, which wastes the transfer just made"
                        " -- expensive for a large snapshot.",
                        _tag, snp.id, snp.idx, _commit_idx, _observed._commit_idx);
        _output.snps_to_drop.push_back(snp.id);
        return false;
    }

    _output.snps_to_drop.push_back(current_snp.id);

    // If the snapshot is local, _commit_idx is larger than snp.idx.
    // Otherwise snp.idx becomes the new commit index.
    _commit_idx = std::max(_commit_idx, snp.idx);
    const auto [units, new_first_index] = _log.apply_snapshot(std::move(snp), max_trailing_entries, max_trailing_bytes);
    _output.snp.emplace(fsm_output::applied_snapshot{
        .snp = _log.get_snapshot(),
        .is_local = local,
        .preserved_log_entries = _log.get_snapshot().idx.value() + 1 - new_first_index.value()});
    if (is_leader()) {
        logger.trace("apply_snapshot[{}]: signal {} available units", _tag, units);
        leader_state().log_limiter_semaphore->signal(units);
    } else if (local && _log_full_reported && !log_is_full() && current_leader()) {
        // We told the leader our log was full, so it stopped replicating and
        // probes us once per tick. Truncating the log just made room: prod it
        // now and it resumes within the round trip. A snapshot from the leader
        // needs none of this: it resumes on the snapshot reply (see
        // install_snapshot_reply()).
        //
        // The "looking for a leader" message does that: the leader answers it by
        // calling replicate_to() straight away (see append_entries_reply), and
        // it clears follower_progress::log_full from this very reply, so real
        // entries follow.
        //
        // An optimization on top of the per-tick probe, so the message may be
        // dropped.
        logger.trace("apply_snapshot[{}]: log usage is down to {}, asking {} to resume replication",
                _tag, _log.memory_usage(), current_leader());
        // Goes through report_log_full() like every other reply, so that the
        // "accepting entries again" transition is logged once, rate limit
        // permitting.
        const bool log_full = report_log_full();
        send_to(current_leader(), append_reply{_current_term, _commit_idx,
                append_reply::rejected{index_t{0}, index_t{0}}, _clock_ok, log_full});
    }
    drop_replicated_entries();
    _sm_events.signal();
    return true;
}

void fsm::drop_replicated_entries() {
    if (!_config.drop_replicated_entries) {
        return;
    }
    auto idx = _log.get_snapshot().idx;
    if (idx == index_t{0}) {
        return;
    }
    // Keep the last applied entry. A member elected leader reads it to tell
    // whether the deposed leader may still hold a lease, see become_leader().
    idx = idx - index_t{1};
    if (is_leader()) {
        // The tracker holds every member: voters, non-voters, the leader
        // itself and, in a joint configuration, both member sets.
        auto min_match_idx = _log.get_snapshot().idx;
        for (const auto& [id, progress] : leader_state().tracker) {
            min_match_idx = std::min(min_match_idx, progress.match_idx);
        }
        // Keep the entry at the lowest match index: the next append_request
        // to that member carries its term, and a later snapshot may move past it.
        if (min_match_idx == index_t{0}) {
            return;
        }
        idx = std::min(idx, min_match_idx - index_t{1});
    }
    const auto units = _log.drop_trailing(idx);
    if (units && is_leader()) {
        logger.trace("drop_replicated_entries[{}]: dropped up to {}, signal {} available units", _tag, idx, units);
        leader_state().log_limiter_semaphore->signal(units);
    }
}

void fsm::transfer_leadership(logical_clock::duration timeout, server_id target) {
    check_is_leader();
    auto leader = leader_state().tracker.find(_my_id);
    if (configuration::voter_count(get_configuration().current) == 1 && leader && leader->can_vote) {
        // If there is only one voter and it is this node we cannot have another node
        // to transfer leadership to
        throw raft::no_other_voting_member();
    }

    if (target) {
        leader_state().leadership_transfer_target = target;
    } else {
        leader_state().leadership_transfer_target.reset();
    }

    // A transfer in flight, e.g. one started on clock loss, already holds the log
    // limiter, which is given back only once.
    if (!leader_state().stepdown) {
        // Stop new requests from coming in
        leader_state().log_limiter_semaphore->consume(_config.max_log_size);
    }
    leader_state().stepdown = _clock.now() + timeout;
    // The log is frozen from here on. A voter missing some of it would lose the
    // election on the log check, so timeout_now goes only to one which has acked it
    // all. If several already have, the one which would lead best gets it. If none
    // has, the append_reply handler sends it to the first voter to ack: we never wait
    // for a particular voter unless the caller named one.
    const auto& only = leader_state().leadership_transfer_target;
    if (const auto* p = best_leader([&] (const follower_progress& f) {
            return f.match_idx == _log.last_idx() && (!only || f.id == *only);
        })) {
        send_timeout_now(p->id);
    }
}

void fsm::send_timeout_now(server_id id) {
    logger.trace("send_timeout_now[{}] send timeout_now to {}", _tag, id);
    send_to(id, timeout_now{_current_term});
    leader_state().timeout_now_sent = id;
    auto me = leader_state().tracker.find(_my_id);
    if (me == nullptr || !me->can_vote) {
        logger.trace("send_timeout_now[{}] become follower", _tag);
        become_follower({});
    }
}

void fsm::broadcast_read_quorum(read_id id) {
    logger.trace("broadcast_read_quorum[{}] send read id {}", _tag, id);
    for (auto&& [_, p] : leader_state().tracker) {
        if (p.can_vote) {
            if (p.id == _my_id) {
                handle_read_quorum_reply(_my_id, read_quorum_reply{_current_term, _commit_idx, id});
            } else {
                send_to(p.id, read_quorum{_current_term, std::min(p.match_idx, _commit_idx), id});
            }
        }
    }
}

void fsm::handle_read_quorum_reply(server_id from, const read_quorum_reply& reply) {
    SCYLLA_ASSERT(is_leader());
    logger.trace("handle_read_quorum_reply[{}] got reply from {} for id {}", _tag, from, reply.id);
    auto& state = leader_state();
    follower_progress* progress = state.tracker.find(from);
    if (progress == nullptr) {
        // A message from a follower removed from the
        // configuration.
        return;
    }
    progress->commit_idx = std::max(progress->commit_idx, reply.commit_idx);
    progress->max_acked_read = std::max(progress->max_acked_read, reply.id);

    if (reply.id <= state.max_read_id_with_quorum) {
        // We already have a quorum for a more resent id, so no need to recalculate
        return;
    }

    read_id new_committed_read = leader_state().tracker.committed(state.max_read_id_with_quorum);

    if (new_committed_read <= state.max_read_id_with_quorum) {
        return; // nothing new is committed
    }

    _output.max_read_id_with_quorum = state.max_read_id_with_quorum = new_committed_read;

    logger.trace("handle_read_quorum_reply[{}] new commit read {}", _tag, new_committed_read);

    _sm_events.signal();
}

std::optional<std::pair<read_id, index_t>> fsm::start_read_barrier(server_id requester) {
    check_is_leader();

    // LeaseGuard: record that a read is being served this term so tick_leader()
    // proactively renews the lease under a read-only workload. Set for both the
    // lease-served and quorum-barrier paths below, since either way keeping the
    // lease warm avoids future quorum round-trips.
    if (leaseguard_enabled()) {
        leader_state().read_since_renewal = true;
    }

    // Make sure that only a leader or a node that is part of the config can request read barrier
    // Nodes outside of the config may never get the data, so they will not be able to read it.
    follower_progress* opt_progress = leader_state().tracker.find(requester);
    if (requester != _my_id && opt_progress == nullptr) {
        throw std::runtime_error(fmt::format("Read barrier requested by a node outside of the configuration {}", requester));
    }

    auto term_for_commit_idx = _log.term_for(_commit_idx);
    SCYLLA_ASSERT(term_for_commit_idx);

    if (*term_for_commit_idx != _current_term) {
        return {};
    }

    // Optimization for read barriers requested on non-voters. A non-voter doesn't receive the read_quorum message, so
    // it might update its commit index only after another leader tick, which would slow down wait_for_apply() at the
    // end of the read barrier. Prevent that by replicating to the non-voting requester here.
    if (requester != _my_id && opt_progress->commit_idx < _commit_idx && opt_progress->match_idx == _log.last_idx()
            && !opt_progress->can_vote) {
        logger.trace("start_read_barrier[{}]: replicate to {} because follower commit_idx={} < commit_idx={}, "
                     "follower match_idx={} == last_idx={}, and follower can_vote={}",
                     _tag, requester, opt_progress->commit_idx, _commit_idx, opt_progress->match_idx,
                     _log.last_idx(), opt_progress->can_vote);
        replicate_to(*opt_progress, true);
    }

    read_id id = next_read_id();

    if (can_serve_lease_read()) {
        // We hold a valid lease. LeaseGuard guarantees no other leader is
        // committing writes while our lease is valid, so our committed state is
        // the most recent in the group and this read is linearizable without
        // contacting followers. Resolve it locally by marking its id as having
        // reached quorum, and suppress the read_quorum broadcast that
        // next_read_id() would otherwise trigger in get_output().
        leader_state().last_read_id_changed = false;
        leader_state().max_read_id_with_quorum = id;
        _output.max_read_id_with_quorum = id;
        logger.trace("start_read_barrier[{}] lease read, resolving id {} locally at commit idx {}",
            _tag, id, _commit_idx);
        return std::make_pair(id, _commit_idx);
    }

    logger.trace("start_read_barrier[{}] starting read barrier with id {}", _tag, id);
    return std::make_pair(id, _commit_idx);
}

void fsm::stop() {
    if (is_leader()) {
        // Become follower to stop accepting requests
        // (in particular, abort waits on log_limiter_semaphore and prevent new ones).
        become_follower({});
    }
}

} // end of namespace raft

auto fmt::formatter<raft::fsm>::format(const raft::fsm& f, fmt::format_context& ctx) const
        -> decltype(ctx.out()) {
    auto out = ctx.out();
    out = fmt::format_to(out, "current term: {}, current leader: {}, len messages: {}, voted_for: {}, commit idx: {}, log ({}), ",
               f._current_term, f.current_leader(), f._messages.size(), f._voted_for, f._commit_idx, f._log);
    out = fmt::format_to(out, "observed (current term: {}, voted for {}, commit index: {}), ",
               f._observed._current_term, f._observed._voted_for, f._observed._commit_idx);
    out = fmt::format_to(out, "current time: {}, last election time: {}, ",
               f._clock.now(), f._last_election_time);
    if (f.is_candidate()) {
        out = fmt::format_to(out, "votes ({}), ", f.candidate_state().votes);
    }
    out = fmt::format_to(out, "messages: {}, ", f._messages.size());
    if (std::holds_alternative<raft::leader>(f._state)) {
        out = fmt::format_to(out, "leader, ");
    } else if (std::holds_alternative<raft::candidate>(f._state)) {
        out = fmt::format_to(out, "candidate");
    } else if (std::holds_alternative<raft::follower>(f._state)) {
        out = fmt::format_to(out, "follower");
    }
    if (f.is_leader()) {
        out = fmt::format_to(out, "followers (");
        for (const auto& [server_id, follower_progress]: f.leader_state().tracker) {
            out = fmt::format_to(out, "{}, {}, {}, ", server_id, follower_progress.next_idx, follower_progress.match_idx);
            if (follower_progress.state == raft::follower_progress::state::PROBE) {
                out = fmt::format_to(out, "PROBE, ");
            } else if (follower_progress.state == raft::follower_progress::state::PIPELINE) {
                out = fmt::format_to(out, "PIPELINE, ");
            }
            out = fmt::format_to(out, "{}; ", follower_progress.in_flight);
        }
        out = fmt::format_to(out, ")");
    }
    return out;
}
