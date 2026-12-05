/*
 * Copyright (C) 2020-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#include "service/raft/raft_rpc.hh"
#include <seastar/core/coroutine.hh>
#include <seastar/core/units.hh>
#include <seastar/coroutine/as_future.hh>
#include <seastar/coroutine/exception.hh>
#include <seastar/util/defer.hh>
#include "gms/inet_address.hh"
#include "serializer_impl.hh"
#include "message/msg_addr.hh"
#include "message/messaging_service.hh"
#include "db/timeout_clock.hh"
#include "service/raft/raft_state_machine.hh"
#include "service/raft/group0_fwd.hh"
#include "utils/error_injection.hh"
#include "utils/exceptions.hh"
#include "idl/raft.dist.hh"

namespace service {

static seastar::logger rlogger("raft_rpc");

using sloc = std::source_location;

static constexpr size_t append_entries_semaphore_limit_bytes = 10_MiB;

raft_ticker_type::time_point timeout() {
    return raft_ticker_type::clock::now() + raft_tick_interval * (raft::ELECTION_TIMEOUT.count() / 2);
}

raft_rpc::raft_rpc(raft_state_machine& sm, netw::messaging_service& ms,
          shared_ptr<raft::failure_detector> failure_detector, raft::group_id gid, raft::server_id my_id,
          lw_shared_ptr<stats> stats)
    : _sm(sm), _group_id(std::move(gid)), _my_id(my_id), _messaging(ms)
    , _failure_detector(std::move(failure_detector))
    , _shutdown_gate("raft_rpc::shutdown")
    , _append_entries_semaphore(append_entries_semaphore_limit_bytes)
    , _stats(std::move(stats))
{}


template <raft_rpc::one_way_kind rpc_kind, typename Verb, typename Msg> void
raft_rpc::one_way_rpc(sloc loc, raft::server_id id,
        Verb&& verb, Msg&& msg) {
    (void)with_gate(_shutdown_gate, [this, loc = std::move(loc), id, &verb, &msg] () mutable {
        if (rpc_kind == one_way_kind::request && !_failure_detector->is_alive(id)) {
            rlogger.debug("{}:{}: {} dropping outgoing message to {} - node is not seen as alive by the failure detector",
                loc.file_name(), loc.line(), loc.function_name(), id);
            return make_ready_future<>();
        }
        return verb(&_messaging, locator::host_id{id.uuid()}, timeout(), _group_id, _my_id, id, std::forward<Msg>(msg))
            .handle_exception([loc = std::move(loc), id] (std::exception_ptr ex) {
                try {
                    std::rethrow_exception(ex);
                } catch (seastar::rpc::timeout_error&) {
                } catch (seastar::rpc::closed_error&) {
                } catch (...) {
                    rlogger.error("Failed to send {} to {}: {:t}", loc.function_name(), id, std::current_exception());
                }
        });
    });
}

template <typename Verb, typename... Args>
auto
raft_rpc::two_way_rpc(sloc loc, raft::server_id id,
        Verb&& verb, Args&&... args) {
    using Fut = decltype(verb(&_messaging, locator::host_id{}, db::no_timeout, _group_id, _my_id, id, std::forward<Args>(args)...));
    using Ret = typename Fut::value_type;
    if (!_failure_detector->is_alive(id)) {
        return make_exception_future<Ret>(raft::destination_not_alive_error(id, loc));
    }
    return verb(&_messaging, locator::host_id{id.uuid()}, db::no_timeout, _group_id, _my_id, id, std::forward<Args>(args)...)
        .handle_exception_type([loc= std::move(loc), id] (const seastar::rpc::closed_error& e) {;
            const auto msg = fmt::format("Failed to execute {}, destination {}: {}", loc.function_name(), id, e);
            rlogger.trace("{}", msg);
            return make_exception_future<Ret>(raft::transport_error(msg));
    });
}

future<raft::snapshot_reply> raft_rpc::send_snapshot(raft::server_id id, const raft::install_snapshot& snap, seastar::abort_source& as) {
    auto l = [](auto&&...args) -> decltype(auto) { return ser::raft_rpc_verbs::send_raft_send_snapshot(std::forward<decltype(args)>(args)...); };
    return two_way_rpc(sloc::current(), id, std::move(l), snap);
}

future<> raft_rpc::send_append_entries(raft::server_id id, const raft::append_request& append_request) {
    if (!_failure_detector->is_alive(id)) {
        rlogger.debug("Failed to send append_entires to {}: node is not seen as alive by the failure detector", id);
        co_return;
    }

    // Serializing raft::append_request for transmission requires approximately the same amount of memory
    // as its size. This means when the Raft library replicates a log item to M servers, the log
    // item is effectively copied M times. To prevent excessive memory usage and potential out-of-memory
    // issues, we limit the total memory consumption of in-flight raft::append_request messages.
    size_t req_size = 0;
    for (const auto& e: append_request.entries) {
        req_size += e->get_size();
    }
    const auto units = std::min(req_size, append_entries_semaphore_limit_bytes);
    auto guard = try_get_units(_append_entries_semaphore, units);
    if (!guard) {
        _stats->append_entries_memory_waits++;
        _stats->append_entries_memory_waiters++;
        auto waiting_done = seastar::defer([this] noexcept {
            _stats->append_entries_memory_waiters--;
        });
        guard = co_await get_units(_append_entries_semaphore, units);
    }
    _stats->append_entries_in_flight_bytes += units;
    auto sending_done = seastar::defer([this, units] noexcept {
        _stats->append_entries_in_flight_bytes -= units;
    });

    co_return co_await ser::raft_rpc_verbs::send_raft_append_entries(&_messaging, locator::host_id{id.uuid()},
            db::no_timeout, _group_id, _my_id, id, append_request);
}

void raft_rpc::send_append_entries_reply(raft::server_id id, const raft::append_reply& reply) {
    auto l = [] (auto&&...args) -> decltype(auto) { return ser::raft_rpc_verbs::send_raft_append_entries_reply(std::forward<decltype(args)>(args)...); };
    one_way_rpc<one_way_kind::reply>(sloc::current(), id, std::move(l), reply);
}

void raft_rpc::send_vote_request(raft::server_id id, const raft::vote_request& vote_request) {
    auto l = [] (auto&&...args) -> decltype(auto) { return ser::raft_rpc_verbs::send_raft_vote_request(std::forward<decltype(args)>(args)...); };
    one_way_rpc<one_way_kind::request>(sloc::current(), id, std::move(l), vote_request);
}

void raft_rpc::send_vote_reply(raft::server_id id, const raft::vote_reply& vote_reply) {
    auto l = [] (auto&&...args) -> decltype(auto) { return ser::raft_rpc_verbs::send_raft_vote_reply(std::forward<decltype(args)>(args)...); };
    one_way_rpc<one_way_kind::reply>(sloc::current(), id, std::move(l), vote_reply);
}

void raft_rpc::send_timeout_now(raft::server_id id, const raft::timeout_now& timeout_now) {
    auto l = [] (auto&&...args) -> decltype(auto) { return ser::raft_rpc_verbs::send_raft_timeout_now(std::forward<decltype(args)>(args)...); };
    one_way_rpc<one_way_kind::request>(sloc::current(), id, std::move(l), timeout_now);
}

void raft_rpc::send_read_quorum(raft::server_id id, const raft::read_quorum& read_quorum) {
    auto l = [] (auto&&...args) -> decltype(auto) { return ser::raft_rpc_verbs::send_raft_read_quorum(std::forward<decltype(args)>(args)...); };
    one_way_rpc<one_way_kind::request>(sloc::current(), id, std::move(l), read_quorum);
}

void raft_rpc::send_read_quorum_reply(raft::server_id id, const raft::read_quorum_reply& read_quorum_reply) {
    auto l = [] (auto&&...args) -> decltype(auto) { return ser::raft_rpc_verbs::send_raft_read_quorum_reply(std::forward<decltype(args)>(args)...); };
    one_way_rpc<one_way_kind::reply>(sloc::current(), id, std::move(l), read_quorum_reply);
}

future<raft::add_entry_reply> raft_rpc::send_add_entry(raft::server_id id, const raft::command& cmd) {
    auto l = [] (auto&&...args) -> decltype(auto) { return ser::raft_rpc_verbs::send_raft_add_entry(std::forward<decltype(args)>(args)...); };
    return two_way_rpc(sloc::current(), id, std::move(l), cmd);
}

future<raft::add_entry_reply> raft_rpc::send_modify_config(raft::server_id id,
        const std::vector<raft::config_member>& add,
        const std::vector<raft::server_id>& del) {
    auto l = [] (auto&&...args) -> decltype(auto) { return ser::raft_rpc_verbs::send_raft_modify_config(std::forward<decltype(args)>(args)...); };
    return two_way_rpc(sloc::current(), id, std::move(l), add, del);
}

future<raft::read_barrier_reply> raft_rpc::execute_read_barrier_on_leader(raft::server_id id, seastar::abort_source* as) {
    if (!_failure_detector->is_alive(id)) {
        co_await coroutine::return_exception(raft::destination_not_alive_error(id));
    }
    // For a request sent without an abort source.
    seastar::abort_source never_aborted;
    auto f = co_await coroutine::as_future(ser::raft_rpc_verbs::send_raft_execute_read_barrier_on_leader(&_messaging,
            locator::host_id{id.uuid()}, db::no_timeout, as ? *as : never_aborted, _group_id, _my_id, id));
    if (f.failed()) {
        auto ex = std::move(f).get_exception();
        if (const auto* e = try_catch<seastar::rpc::closed_error>(ex)) {
            const auto msg = fmt::format("Failed to execute {}, destination {}: {}", sloc::current().function_name(), id, *e);
            rlogger.trace("{}", msg);
            co_await coroutine::return_exception(raft::transport_error(msg));
        }
        if (try_catch<abort_requested_exception>(ex)) {
            co_await coroutine::return_exception(raft::request_aborted(
                    fmt::format("Aborted while waiting for the read barrier on leader {}", id)));
        }
        co_await coroutine::return_exception_ptr(std::move(ex));
    }
    co_return std::move(f).get();
}

future<> raft_rpc::abort() {
    return _shutdown_gate.close();
}

void raft_rpc::append_entries(raft::server_id from, raft::append_request append_request) {
    _client->append_entries(from, std::move(append_request));
}

void raft_rpc::append_entries_reply(raft::server_id from, raft::append_reply reply) {
    _client->append_entries_reply(from, std::move(reply));
}

void raft_rpc::request_vote(raft::server_id from, raft::vote_request vote_request) {
    _client->request_vote(from, vote_request);
}

void raft_rpc::request_vote_reply(raft::server_id from, raft::vote_reply vote_reply) {
    _client->request_vote_reply(from, vote_reply);
}

void raft_rpc::timeout_now_request(raft::server_id from, raft::timeout_now timeout_now) {
    _client->timeout_now_request(from, timeout_now);
}

void raft_rpc::read_quorum_request(raft::server_id from, raft::read_quorum check_quorum) {
    _client->read_quorum_request(from, check_quorum);
}

void raft_rpc::read_quorum_reply(raft::server_id from, raft::read_quorum_reply check_quorum_reply) {
    _client->read_quorum_reply(from, check_quorum_reply);
}

// Simple helper that throws `raft::stopped_error` instead of `gate_closed_exception` on shutdown.
template <typename F>
auto raft_with_gate(gate& g, F&& f) -> decltype(f()) {
    if (g.is_closed()) {
        throw raft::stopped_error{};
    }
    return with_gate(g, std::forward<F>(f));
}

future<raft::read_barrier_reply> raft_rpc::execute_read_barrier(raft::server_id from) {
    return raft_with_gate(_shutdown_gate, [&] {
        return _client->execute_read_barrier(from, nullptr);
    });
}

future<raft::snapshot_reply> raft_rpc::apply_snapshot(raft::server_id from, raft::install_snapshot snp) {
    if (_shutdown_gate.is_closed()) {
        throw raft::stopped_error{};
    }
    // Hold the gate for the whole call, so that abort() does not resolve
    // while the transfer (or its continuation) is still running.
    // This is an explicit holder rather than raft_with_gate() on each call: the gate
    // would be released while parked between the two, and abort() could then complete
    // and destroy this object before the continuation runs.
    auto holder = _shutdown_gate.hold();
    co_await _sm.transfer_snapshot(from, snp.snp);
    co_await utils::get_local_injector().inject("raft_rpc_apply_snapshot_after_transfer", utils::wait_for_message(std::chrono::seconds(300)));
    // abort() may have run during the transfer. `_client` must not be called after
    // that, and there must be no suspension point between this check and the call.
    if (_shutdown_gate.is_closed()) {
        throw raft::stopped_error{};
    }
    co_return co_await _client->apply_snapshot(from, std::move(snp));
}

future<raft::add_entry_reply> raft_rpc::execute_add_entry(raft::server_id from, raft::command cmd) {
    return raft_with_gate(_shutdown_gate, [&] {
        return _client->execute_add_entry(from, std::move(cmd), nullptr);
    });
}

future<raft::add_entry_reply> raft_rpc::execute_modify_config(raft::server_id from,
    std::vector<raft::config_member> add,
    std::vector<raft::server_id> del) {
    return raft_with_gate(_shutdown_gate, [&] {
        return _client->execute_modify_config(from, std::move(add), std::move(del), nullptr);
    });
}

} // end of namespace service
