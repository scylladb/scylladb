/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include "service/strong_consistency/snapshot_transfer.hh"

#include <seastar/core/coroutine.hh>
#include <seastar/core/with_scheduling_group.hh>
#include <seastar/coroutine/as_future.hh>
#include "db/config.hh"
#include "gms/feature_service.hh"
#include "locator/abstract_replication_strategy.hh"
#include "message/messaging_service.hh"
#include "replica/database.hh"
#include "service/strong_consistency/raft_resize_tracker.hh"
#include "service/topology_guard.hh"
#include "service/topology_state_machine.hh"
#include "streaming/stream_blob.hh"
#include "streaming/stream_reason.hh"
#include "utils/error_injection.hh"
#include "utils/on_internal_error.hh"
#include "serializer_impl.hh"
#include "idl/strong_consistency/groups_manager.dist.hh"

namespace service::strong_consistency {

static logging::logger logger("sc_snapshot_transfer");

// The handler's own wait, plus the time its reply takes, so that the receiver gets the
// handler's error rather than a timeout of its own.
static constexpr auto prepare_rpc_timeout = snapshot_sender_apply_timeout + std::chrono::seconds(10);

// A call racing an abort can fail with another error, e.g. a closed connection. The caller
// tells an abort from a failure by type.
template <typename T>
static future<T> translate_abort(future<T> result, abort_source& as) {
    if (result.failed() && as.abort_requested()) {
        result.ignore_ready_future();
        return make_exception_future<T>(as.abort_requested_exception_ptr());
    }
    return result;
}

tablet_snapshot_transfer::tablet_snapshot_transfer(snapshot_transfer_context& ctx, locator::global_tablet_id tablet,
        raft::group_id gid)
    : _ctx(ctx)
    , _tablet(tablet)
    , _group_id(gid)
{
}

void tablet_snapshot_transfer::check_can_transfer() {
    if (!_ctx.features.file_stream || !_ctx.db.get_config().enable_file_stream()) {
        throw std::runtime_error(fmt::format("group {}: snapshot transfer copies the tablet with file streaming, "
                "which needs the FILE_STREAM cluster feature and enable_file_stream", _group_id));
    }
    // The copy does not carry the resize markers stored in system.raft_groups, see the FIXME
    // at state_machine::transfer_snapshot().
    if (_ctx.resize_tracker.is_resize_parent_or_child(_group_id)) {
        throw std::runtime_error(fmt::format("group {}: a snapshot transfer to a group in a resize is not supported",
                _group_id));
    }
    // Object-storage sstables are copied by CLONE_SSTABLE. The end of the stream does not wait
    // for the CLONE_SSTABLE handlers, and no topology guard fences them, so a late clone could
    // land after the transfer ended, e.g. after an adoption drop.
    if (_ctx.db.find_column_family(_tablet.table).get_storage_options().is_object_storage_type()) {
        throw std::runtime_error(fmt::format("group {}: snapshot transfer of a table on object storage is not supported",
                _group_id));
    }
}

future<snapshot_transfer_metadata> tablet_snapshot_transfer::prepare(raft::server_id from, raft::index_t snapshot_idx,
        abort_source& as) {
    auto reply = co_await coroutine::as_future(ser::groups_manager_rpc_verbs::send_prepare_snapshot_transfer(&_ctx.ms,
            locator::host_id(from.uuid()), netw::messaging_service::clock_type::now() + prepare_rpc_timeout, as,
            from, _tablet, _group_id, snapshot_idx));
    co_return co_await translate_abort(std::move(reply), as);
}

future<> tablet_snapshot_transfer::do_stream(raft::server_id from, abort_source& as) {
    // Keeps the table object alive: tablet_stream_files() reads it after a suspension, and a
    // concurrent DROP TABLE could destroy it by then.
    const auto table_ptr = _ctx.db.find_column_family(_tablet.table).shared_from_this();
    auto& table = *table_ptr;
    // Copied out of the replication map, which is not held across the copy: it would block
    // the topology barriers for its whole length.
    const auto [range, my_id] = std::invoke([&] {
        const auto erm = table.get_effective_replication_map();
        const auto& token_metadata = erm->get_token_metadata();
        const auto& tablet_map = token_metadata.tablets().get_tablet_map(_tablet.table);
        if (!tablet_maps_to_group(tablet_map, _tablet.tablet, _group_id)) {
            throw std::runtime_error(fmt::format("group {}: tablet {} is not served by this group any more",
                    _group_id, _tablet));
        }
        return std::make_pair(tablet_map.get_token_range(_tablet.tablet), token_metadata.get_my_id());
    });
    const auto ops_id = streaming::file_stream_id::create_random_id();
    logger.info("group {}: copying tablet {}, range {}, from {} in file stream {}", _group_id, _tablet, range, from, ops_id);
    // No topology guard fences a STREAM_BLOB handler that still stores a file after the stream
    // ended, so the stream waits for those handlers: data dropped after the wait stays dropped.
    // CLONE_SSTABLE handlers are not waited for, see check_can_transfer().
    const auto response = co_await streaming::tablet_stream_files(ops_id, table, range, locator::host_id(from.uuid()),
            my_id, this_shard_id(), _ctx.ms, as, service::null_topology_guard, streaming::stream_reason::rebuild,
            streaming::drain_stream_handlers::yes);
    logger.info("group {}: copied tablet {} from {} in file stream {}, {} bytes", _group_id, _tablet, from, ops_id,
            response.stream_bytes);
}

future<> tablet_snapshot_transfer::stream(raft::server_id from, abort_source& as) {
    auto copied = co_await coroutine::as_future(with_scheduling_group(_ctx.streaming_sg, [this, from, &as] {
        return do_stream(from, as);
    }));
    co_await translate_abort(std::move(copied), as);
}

std::optional<semaphore_units<>> tablet_snapshot_transfer::try_acquire_transfer_slot() {
    if (utils::get_local_injector().enter("sc_snapshot_transfer_no_free_slot")) {
        return std::nullopt;
    }
    return try_get_units(_ctx.transfer_slots, 1);
}

void tablet_snapshot_transfer::transfer_failed(std::exception_ptr error) noexcept {
    logger.log(log_level::warn, _failure_log_rate_limit, "group {}: snapshot transfer of tablet {} failed: {}",
            _group_id, _tablet, error);
    try {
        _failures(error);
    } catch (...) {
        on_internal_error_noexcept(logger, fmt::format("group {}: an observer of a failed snapshot transfer threw: {}",
                _group_id, std::current_exception()));
    }
}

utils::observable<std::exception_ptr>::observer tablet_snapshot_transfer::observe_failures(
        std::function<void(std::exception_ptr)> on_failure) {
    return _failures.observe(std::move(on_failure));
}

} // namespace service::strong_consistency
