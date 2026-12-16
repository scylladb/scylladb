/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <seastar/core/abort_source.hh>
#include <seastar/core/gate.hh>
#include <seastar/core/semaphore.hh>
#include <seastar/core/shard_id.hh>
#include <seastar/coroutine/maybe_yield.hh>
#include <seastar/core/on_internal_error.hh>
#include <seastar/util/defer.hh>
#include <ranges>
#include "state_machine.hh"
#include "db/schema_tables.hh"
#include "mutation/frozen_mutation.hh"
#include "schema/schema_registry.hh"
#include "serializer_impl.hh"
#include "idl/strong_consistency/state_machine.dist.hh"
#include "idl/strong_consistency/state_machine.dist.impl.hh"
#include "replica/database.hh"
#include "service/migration_manager.hh"
#include "db/system_keyspace.hh"
#include "utils/error_injection.hh"
#include "schema/schema_registry.hh"
#include "service/strong_consistency/raft_commitlog.hh"
#include "service/strong_consistency/raft_groups_storage.hh"
#include "service/strong_consistency/raft_resize_tracker.hh"
#include "service/strong_consistency/snapshot_state.hh"
#include "message/messaging_service.hh"
#include "service/topology_state_machine.hh"
#include "idl/strong_consistency/groups_manager.dist.hh"
#include "sstables/sstables.hh"
#include "sstables/sstables_manager.hh"
#include "sstables/storage.hh"
#include "streaming/stream_blob.hh"
#include "utils/latency.hh"
#include "utils/exponential_backoff_retry.hh"

using namespace std::chrono_literals;

namespace service::strong_consistency {

static logging::logger logger("sc_state_machine");

namespace {

// The data of a group received from another replica, and the state which goes with it.
struct received_snapshot {
    // Sealed, but not a part of the table.
    std::vector<sstables::shared_sstable> sstables;
    snapshot_state state;
    // Of the table, when the data was received.
    size_t tablet_count;
};

struct fetched_snapshot {
    raft::snapshot_descriptor descriptor;
    received_snapshot data;
};

// Nothing else paces the transfers: a node which was down may need one for each of its
// tablets at once. Of the shard.
constexpr size_t max_concurrent_snapshot_fetches = 2;
thread_local semaphore snapshot_fetches{max_concurrent_snapshot_fetches};

} // anonymous namespace

mutation make_resize_marker_mutation(raft::group_id gid, shard_id shard, const resize_marker& marker) {
    auto s = db::system_keyspace::raft_groups();
    auto pk = partition_key::from_exploded(*s, {
        short_type->decompose(int16_t(shard)),
        timeuuid_type->decompose(gid.id),
    });
    mutation m(s, std::move(pk));
    const auto ckey = clustering_key::make_empty();
    const auto ts = next_raft_groups_row_timestamp();
    switch (marker.kind) {
    case resize_marker_kind::start_resize:
        m.set_clustered_cell(ckey, "start_resize", data_value(true), ts);
        break;
    case resize_marker_kind::end_resize:
        m.set_clustered_cell(ckey, "end_resize", data_value(int64_t(marker.timestamp)), ts);
        break;
    }
    return m;
}

class state_machine : public raft_state_machine {
    // No tablet id: a resize renumbers the tablets while the group lives on. The table finds
    // the group's data by _group_id.
    table_id _table;
    raft::group_id _group_id;
    replica::database& _db;
    service::migration_manager& _mm;
    db::system_keyspace& _sys_ks;
    netw::messaging_service& _ms;
    raft_groups_storage& _persistence;
    raft_resize_tracker& _resize_tracker;
    lw_shared_ptr<state_machine_stats> _stats;

    abort_source _as;
    gate _repair_time_updates;
    gate _transfer_gate;
    // A snapshot which was fetched and which raft has neither stored nor given up yet.
    std::optional<fetched_snapshot> _fetched;
    bool _fetching = false;
    // Held by apply() for a batch and by replace_with_received_snapshot(): a batch which raft handed out
    // before it accepted the snapshot must not run on top of the snapshot's data.
    semaphore _apply_lock{1};

public:
    state_machine(table_id table,
        raft::group_id gid,
        replica::database& db,
        service::migration_manager& mm,
        db::system_keyspace& sys_ks,
        netw::messaging_service& ms,
        raft_groups_storage& persistence,
        raft_resize_tracker& resize_tracker,
        lw_shared_ptr<state_machine_stats> stats)
        : _table(table)
        , _group_id(gid)
        , _db(db)
        , _mm(mm)
        , _sys_ks(sys_ks)
        , _ms(ms)
        , _persistence(persistence)
        , _resize_tracker(resize_tracker)
        , _stats(std::move(stats))
    {
        _persistence.set_on_snapshot_stored([this] (const raft::snapshot_descriptor& snp) {
            return on_snapshot_stored(snp);
        });
    }

private:
    // Report a batch as applied when it never will be, because its table or
    // keyspace is gone. A record is released only once its last command applies,
    // so without the report the record stays at the front of the queue for good.
    // Releases are front-first, so the whole queue freezes behind it and every segment
    // the group holds stays dirty. Safe: no memtable holds this batch's data.
    void note_batch_discarded(const raft::log_entry_ptr_list& command) {
        if (!command.empty()) {
            _persistence.note_applied(command.back()->idx);
        }
    }

    // A committed write cannot be skipped, and an error out of apply() stops the
    // group's applier for good, so the barrier is retried until it succeeds or the
    // state machine is aborted.
    future<> wait_for_group0_barrier() {
        static thread_local logging::logger::rate_limit rate_limit(std::chrono::seconds(10));
        auto backoff = exponential_backoff_retry(100ms, 10s);
        while (true) {
            try {
                co_await _mm.get_group0_barrier().trigger(false, &_as);
                co_return;
            } catch (...) {
                // An abort is not a failure: the group is being torn down.
                _as.check();
                logger.log(log_level::warn, rate_limit, "apply(): the group0 barrier for table {}, group_id={} failed, retrying: {}",
                    _table, _group_id, std::current_exception());
            }
            co_await backoff.retry(_as);
        }
    }

    future<> apply_seal(raft_seal s) {
        // Also for a seal skipped below: the writes applied again after a restart
        // must not mix both sides of it in one memtable.
        _db.find_column_family(_table).rotate_memtables(_group_id);
        auto m = _persistence.seal_mutation(s);
        if (!m) {
            co_return;
        }
        // Once the row is written, add_seal() must not fail, or the row would
        // hold a seal that memory misses.
        _persistence.reserve_seal();
        co_await _db.apply_in_memory(*m, m->schema()->table(),
                _persistence.pin_raft_groups_for_apply(s.idx), db::no_timeout);
        _persistence.add_seal(s);
    }

    future<> apply_promote(raft::index_t idx, raft::index_t seal_idx) {
        auto m = _persistence.promote_mutation(seal_idx);
        if (!m) {
            co_return;
        }
        co_await _db.apply_in_memory(*m, m->schema()->table(),
                _persistence.pin_raft_groups_for_apply(idx), db::no_timeout);
        _persistence.promote_seal(seal_idx);
        // The seal's rotated memtables are flushed in the background, so as not to block the
        // apply. They must be flushed before the seal becomes the repair time, so wait for them
        // here, off the apply path. After abort(), the group's next start records the promoted seal.
        if (_repair_time_updates.is_closed()) {
            co_return;
        }
        (void)with_gate(_repair_time_updates, [this, table = _db.find_column_family(_table).shared_from_this(),
                ts = _persistence.promoted_seal()->ts] {
            return record_promoted_seal_after_flushes(table, ts);
        }).handle_exception([gid = _group_id, table = _table] (std::exception_ptr ep) {
            logger.warn("group {}: recording the promoted seal in table {} failed: {:t}", gid, table, ep);
        });
    }

    future<> record_promoted_seal_after_flushes(lw_shared_ptr<replica::table> table, api::timestamp_type ts) {
        co_await table->await_started_flushes();
        if (_as.abort_requested()) {
            co_return;
        }
        // By the group id: the table finds the group's data anew, after the wait.
        record_promoted_seal(*table, _group_id, ts);
        // The sstables up to the seal may be merged now, and their tombstones purged.
        table->trigger_compaction(_group_id);
    }

public:
    future<> apply(raft::log_entry_ptr_list command) override {
        static thread_local logging::logger::rate_limit rate_limit(std::chrono::seconds(10));
        // Before anything can wait: raft checked just now that no snapshot covers the batch.
        const auto units = co_await get_units(_apply_lock, 1);
        try {
            co_await utils::get_local_injector().inject("strong_consistency_state_machine_wait_before_apply", utils::wait_for_message(20min));
            logger.trace("Table {}, raft group {}, applies {} entries, indexes {} to {}.",
                _table, _group_id, command.size(), command.front()->idx, command.back()->idx);
            // One store for the whole batch, so that commands written with the same
            // schema version resolve their schema only once.
            schema_store schemas(_db, _sys_ks, [this]() -> future<> {
                ++_stats->schema_barrier_waits;
                if (utils::get_local_injector().enter("disable_raft_drop_append_entries_for_specified_group")) {
                    utils::get_local_injector().disable("raft_drop_incoming_append_entries_for_specified_group");
                }
                logger.debug("apply(): waiting for the group0 barrier for table {}, group_id={}", _table, _group_id);
                co_await wait_for_group0_barrier();
            });
            // Apply the commands sequentially to preserve linearizability.
            // E.g., for writes A-B-C-D, a reader must observe
            // them in that order and never see A-C or A-D skipping intermediate values.
            for (size_t i = 0; i < command.size(); ++i) {
                utils::latency_counter lc;
                lc.start();
                auto cmd = detail::deserialize_raft_command(command[i]);
                if (const auto* marker = std::get_if<resize_marker>(&cmd.change)) {
                    logger.log(log_level::trace, rate_limit, "apply(): applying the {} marker of group {}",
                        marker->kind, _group_id);
                    auto m = make_resize_marker_mutation(_group_id, this_shard_id(), *marker);
                    // We pin the segment under system.raft_groups, which the marker's row goes to.
                    co_await _db.apply_in_memory(m, m.schema()->table(),
                            _persistence.pin_raft_groups_for_apply(command[i]->idx), db::no_timeout);
                    _resize_tracker.mark_resize_phase(_group_id, *marker);
                    _persistence.note_applied(command[i]->idx);
                    continue;
                }
                if (const auto* tc = std::get_if<truncate_command>(&cmd.change)) {
                    auto record = _persistence.last_truncate();
                    // The record goes to the system.raft_groups memtable with this reference.
                    co_await apply_truncate_command(_db, _table, _group_id, command[i]->idx, *tc, record,
                            _persistence.pin_raft_groups_for_apply(command[i]->idx));
                    _persistence.set_last_truncate(record);
                    _persistence.note_applied(command[i]->idx);
                    continue;
                }
                if (const auto* s = std::get_if<seal_command>(&cmd.change)) {
                    logger.log(log_level::trace, rate_limit, "apply(): applying the seal of group {} at {}",
                        _group_id, command[i]->idx);
                    co_await apply_seal(raft_seal{.idx = command[i]->idx, .ts = s->timestamp});
                    _persistence.note_applied(command[i]->idx);
                    continue;
                }
                if (const auto* p = std::get_if<promote_command>(&cmd.change)) {
                    logger.log(log_level::trace, rate_limit, "apply(): promoting the seal of group {} at {}",
                        _group_id, p->seal_idx);
                    co_await apply_promote(command[i]->idx, p->seal_idx);
                    _persistence.note_applied(command[i]->idx);
                    continue;
                }
                auto& mut = std::get<write_mutation>(cmd.change).mutation;
                auto schema = co_await schemas.resolve_and_upgrade(mut);
                // Taken after the schema resolution, which may yield on the
                // group0 barrier.
                auto commitlog_pin = _persistence.pin_target_table_for_apply(command[i]->idx);
                if (utils::get_local_injector().enter("strong_consistency_state_machine_abort_before_apply_in_memory")) {
                    throw std::runtime_error("strong_consistency_state_machine_abort_before_apply_in_memory");
                }
                // Concurrent apply_in_memory() calls can complete out of order under memory pressure
                // (suspended at run_when_memory_available()), making mutations visible out of Raft log order.
                // Therefore we must await each apply_in_memory() sequentially to preserve Raft log order.
                // apply_in_memory() skips the write counters of database::apply(), so count here.
                try {
                    co_await _db.apply_in_memory(mut, std::move(schema), std::move(commitlog_pin), db::no_timeout, db::noop_large_data_guardrail::instance());
                } catch (...) {
                    ++_db.get_stats().total_writes_failed;
                    throw;
                }
                ++_db.get_stats().total_writes;
                _stats->apply_latency.add(lc.stop().latency());
                _persistence.note_write(mut.representation().size());
                _persistence.note_applied(command[i]->idx);
            }
        } catch (replica::no_such_column_family&) {
            // If the table doesn't exist, it means it was already dropped.
            // This cannot happen if the table wasn't created yet on the node
            // because the state machine is created only after the table is created
            // (see `schema_applier::commit_on_shard()` and `storage_service::commit_token_metadata_change()`).
            // In this case, we should just ignore mutations without throwing an error.
            logger.log(log_level::warn, rate_limit, "apply(): table {} was already dropped, ignoring mutations", _table);
            note_batch_discarded(command);
        } catch (replica::no_such_keyspace&) {
            // Thrown when DROP KEYSPACE races with the raft applier fiber.
            // The path: schema_store::resolve_and_upgrade() calls
            // local_schema_registry().get_or_null(schema_version), which may
            // trigger lazy unfreezing of a cached frozen_schema. Unfreezing
            // re-parses column types via cql_type_parser::parse(), which
            // consults db_user_types_storage::get(ks_name), which calls
            // database::find_keyspace() — and that throws no_such_keyspace
            // if the keyspace was concurrently dropped.
            // Safe to ignore: the table's raft group is about to be destroyed
            // by schedule_raft_group_deletion() anyway.
            logger.log(log_level::warn, rate_limit, "apply(): keyspace for table {} was already dropped, ignoring mutations", _table);
            note_batch_discarded(command);
        } catch (const abort_requested_exception& ex) {
            // The exception can be thrown by schema_store::resolve_and_upgrade.
            // It means that the Raft group is being removed.
            //
            // No note_batch_discarded() here, unlike the two arms above. abort() is
            // called only while the group is torn down, and the teardown gives up the
            // whole queue (raft_commitlog::release_all(), or the destructor), so no
            // record is left waiting for the batch.
            //
            // Technically, throwing an exception from a state machine
            // may result in killing the corresponding Raft instance:
            // cf. the description of raft::state_machine:
            //
            //  "Any of the functions may return an error, but it will kill the
            //   raft instance that uses it. Depending on what state the failure
            //   leaves the state is the raft instance will either have to be recreated
            //   with the same state machine and rejoined the cluster with the same server_id
            //   or it new raft instance will have to be created with empty state machine and
            //   it will have to rejoin to the cluster with different server_id through
            //   configuration change."
            //
            // Fortunately, in strong consistency, we use the default Raft server
            // implementation, which handles abort_requested_exception thrown by
            // raft::state_machine::apply -- it will simply end the applier fiber.
            logger.debug("apply(): execution for table {}, group_id={} aborted due to: {}",
                _table, _group_id, ex);
            throw;
        }
         catch (...) {
            // Nested, so that the Raft server can still tell what the error is.
            std::throw_with_nested(std::runtime_error(::format(
                "table {}, group id {}: error while applying mutations of entries {} to {}",
                _table, _group_id, command.front()->idx, command.back()->idx)));
        }
    }

    future<raft::snapshot_id> take_snapshot() override {
        // There is nothing to take: the tablet's data is the snapshot, and a replica which
        // needs it gets the data as it is when it asks. The id only names the snapshot.
        return make_ready_future<raft::snapshot_id>(raft::snapshot_id(utils::make_random_uuid()));
    }

    void drop_snapshot(raft::snapshot_id id) override {
        // Only a fetched snapshot holds anything.
        (void)try_with_gate(_transfer_gate, [this, id] {
            return discard_fetched(id);
        }).handle_exception_type([] (const gate_closed_exception&) {});
    }

    future<> load_snapshot(raft::snapshot_id id) override {
        // Raft calls this to make the state machine take its state from the snapshot: after
        // a received snapshot is stored, and at every start. Here there is nothing to take.
        // A received snapshot replaced the tablet's data already, in on_snapshot_stored(),
        // and at start the tablet's sstables are its state.
        return make_ready_future<>();
    }

    // Raft stores a snapshot before any entry above it. A received one replaces the tablet's data here, not
    // in load_snapshot(), so that the disk never holds such entries beside the old data.
    future<> on_snapshot_stored(const raft::snapshot_descriptor& snp) {
        if (!_fetched || _fetched->descriptor.id != snp.id) {
            // Taken here: the tablet has its data.
            co_return;
        }
        auto fetched = *std::exchange(_fetched, std::nullopt);
        _fetching = true;
        auto done = defer([this] () noexcept { _fetching = false; });
        // Failing would stop raft's io fiber, and returning would let raft write the entries above a
        // snapshot the tablet doesn't have. So retry, until the data is replaced or the group is stopped.
        exponential_backoff_retry backoff(1s, 10s);
        while (!co_await replace_with_received_snapshot(fetched)) {
            try {
                co_await backoff.retry(_as);
            } catch (...) {
                // Aborted, or no memory for the timer.
            }
            co_await coroutine::maybe_yield();
            if (_as.abort_requested()) {
                co_await unlink_sstables_to_delete(std::move(fetched.data.sstables));
                _as.check();
            }
        }
    }

    future<> snapshot_not_accepted(raft::snapshot_id id) override {
        return discard_fetched(id);
    }

    future<> abort() override {
        logger.debug("abort(): Aborting state machine for group {}", _group_id);
        _as.request_abort();
        co_await _repair_time_updates.close();
        co_await _transfer_gate.close();
    }

    // Received sstables go into the table as they are, and a split would leave them uncut.
    // FIXME: receive a snapshot while the tablets are resized.
    void check_not_resizing(size_t tablet_count) const {
        const auto& tmap = _db.get_token_metadata().tablets().get_tablet_map(_table);
        if (tmap.resize_decision().split_or_merge() || tmap.tablet_count() != tablet_count) {
            throw std::runtime_error(fmt::format("group {}: can't receive a snapshot while the tablets of table {} are resized",
                    _group_id, _table));
        }
    }

    future<> store_sstables_to_delete(std::span<const sstables::generation_type> added,
            std::span<const sstables::generation_type> removed) {
        auto m = make_sstables_to_delete_mutation(_group_id, this_shard_id(), added, removed, next_raft_groups_row_timestamp());
        // An sstable has to be on the list before it is sealed. A removal lost in a crash
        // leaves the name of a file which is gone.
        co_await apply_to_raft_groups_without_commitlog(_db, std::move(m), !added.empty());
    }

    // Deletes the sstables and takes them off the group's list. Doesn't fail: what could not
    // be deleted stays on the list.
    future<> unlink_sstables_to_delete(std::vector<sstables::shared_sstable> to_unlink) noexcept {
        try {
            std::vector<sstables::generation_type> deleted;
            for (const auto& sst : to_unlink) {
                // unlink() doesn't report a failure. An sstable which lost its TOC is deleted
                // at the next start, so it can go off the list. Object storage removes the
                // objects with the last reference, and keeps the mark for it unless the removal
                // could not be recorded.
                co_await sst->unlink();
                const bool failed = sst->get_storage().is_object_storage()
                        ? !sst->marked_for_deletion()
                        : co_await sst->get_storage().exists(*sst, sstables::component_type::TOC);
                if (failed) {
                    logger.warn("group {}: failed to delete {}", _group_id, sst->toc_filename());
                } else {
                    deleted.push_back(sst->generation());
                }
            }
            co_await store_sstables_to_delete({}, deleted);
        } catch (...) {
            logger.warn("group {}: failed to delete sstables: {}", _group_id, std::current_exception());
        }
    }

    // Gets the data of the group from the replica `from`, which has applied the log up to `idx`,
    // and the state which goes with it. The tablet keeps its own data: the received sstables
    // are left beside it, recorded as sstables to delete until they replace it.
    future<received_snapshot> receive_snapshot(raft::server_id from, raft::index_t idx) {
        const auto holder = _transfer_gate.hold();
        const auto tablet_count = _db.get_token_metadata().tablets().get_tablet_map(_table).tablet_count();
        check_not_resizing(tablet_count);
        logger.info("group {}: receiving the snapshot at {} from {}", _group_id, idx, from);
        co_await utils::get_local_injector().inject("sc_snapshot_transfer_receiver_fetch", utils::wait_for_message(5min, &_as));

        const snapshot_request req{
            .group_id = _group_id,
            .idx = idx,
            .ops_id = streaming::file_stream_id::create_random_id(),
            .target_host = _db.get_token_metadata().get_my_id(),
            .target_shard = this_shard_id(),
            .applied_idx = _persistence.applied_index(),
        };
        std::optional<snapshot_state> state;
        auto sstables = co_await streaming::receive_tablet_stream(req.ops_id, streaming::keep_outside_table::yes, [&] () -> future<> {
            state = co_await ser::groups_manager_rpc_verbs::send_stream_group_snapshot(&_ms, locator::host_id{from.uuid()}, _as, from, req);
        });
        std::exception_ptr ex;
        try {
            // The source may know columns this node doesn't yet. A reader refuses an sstable
            // with such a column, so learn them before the sstables can become the tablet's.
            if (const auto s = local_schema_registry().get_or_null(state->schema_version); !s || !s->is_synced()) {
                logger.debug("group {}: the snapshot from {} has schema version {}, unknown here, running a group0 read barrier",
                        _group_id, from, state->schema_version);
                co_await _mm.get_group0_barrier().trigger(false, &_as);
            }
            check_not_resizing(tablet_count);

            // Recorded before they are sealed: a sealed sstable which is not recorded would
            // become a part of the table at the next start.
            const auto generations = sstables | std::views::transform(&sstables::sstable::generation) | std::ranges::to<std::vector>();
            co_await store_sstables_to_delete(generations, {});
            for (const auto& sst : sstables) {
                co_await sst->seal_sstable(sst->manager().configure_writer(sst->get_origin()).backup);
            }
            logger.info("group {}: received the snapshot at {} from {}, {} sstables{}", _group_id, idx, from, sstables.size(),
                    state->optimized ? ", to add to the tablet's data" : "");
            co_return received_snapshot{.sstables = std::move(sstables), .state = std::move(*state), .tablet_count = tablet_count};
        } catch (...) {
            ex = std::current_exception();
        }
        co_await unlink_sstables_to_delete(std::move(sstables));
        std::rethrow_exception(ex);
    }

    future<> discard_fetched(raft::snapshot_id id) noexcept {
        if (!_fetched || _fetched->descriptor.id != id) {
            return make_ready_future<>();
        }
        logger.info("group {}: the snapshot at {} is not used, deleting its {} sstables",
                _group_id, _fetched->descriptor.idx, _fetched->data.sstables.size());
        auto sstables = std::move(_fetched->data.sstables);
        _fetched.reset();
        return unlink_sstables_to_delete(std::move(sstables));
    }

    // Fetches a snapshot for on_snapshot_stored(). One at a time: the leader may send the same
    // snapshot again while the first one is still on its way through raft.
    future<> fetch_snapshot(raft::server_id from, raft::snapshot_descriptor snp) {
        if (_fetching || _fetched) {
            throw std::runtime_error(fmt::format("group {}: another snapshot is being received", _group_id));
        }
        _fetching = true;
        auto fetched = defer([this] () noexcept { _fetching = false; });
        const auto units = co_await get_units(snapshot_fetches, 1, _as);
        auto data = co_await receive_snapshot(from, snp.idx);
        _fetched.emplace(std::move(snp), std::move(data));
    }

    // Makes a fetched snapshot the group's state. First on disk, with one write of the
    // group's row: a restart from then on starts from the snapshot. Then in memory, by
    // swapping the tablet's sstables: reads from then on see the snapshot's data.
    // An optimized snapshot holds only the data above its promoted seal: the tablet has
    // the rest, so it keeps its sstables and the received ones are added to them.
    // False if it failed before the row was written.
    future<bool> replace_with_received_snapshot(fetched_snapshot& snp) {
        static thread_local logging::logger::rate_limit rate_limit(std::chrono::seconds(10));
        auto& state = snp.data.state;
        logger.info("group {}: {} the tablet's data with the snapshot at {}, {} sstables", _group_id,
                state.optimized ? "extending" : "replacing", snp.descriptor.idx, snp.data.sstables.size());
        std::vector<sstables::generation_type> replaced;
        bool row_written = false;
        gate::holder holder;
        std::exception_ptr ex;
        try {
            const auto received = snp.data.sstables | std::views::transform(&sstables::sstable::generation) | std::ranges::to<std::vector>();
            holder = _transfer_gate.hold();
            // Keeps writes out of the tablet.
            // A batch which waits for a schema holds it for long, and raft's io fiber waits
            // here with it: the replica stores nothing and grants no vote in that time.
            const auto units = co_await get_units(_apply_lock, 1, _as);
            _as.check();
            utils::get_local_injector().inject("sc_snapshot_transfer_fail_before_row_write", [] {
                throw std::runtime_error("sc_snapshot_transfer_fail_before_row_write");
            });
            // The switch on disk, one durable write of the group's row:
            //  - the group's snapshot is the received one,
            //  - the received sstables go off the list of sstables to delete, the tablet's
            //    old ones go on it,
            //  - the seals and the truncate record are the received ones.
            // When the write is done the group's position moves to the snapshot and its
            // log up to the snapshot is forgotten, in memory, with no yield in between.
            auto update_snapshot_on_disk = [&] (const std::vector<sstables::shared_sstable>& old_sstables) -> future<> {
                replaced = old_sstables | std::views::transform(&sstables::sstable::generation) | std::ranges::to<std::vector>();
                co_await _persistence.update_snapshot_on_disk(snp.descriptor, [&] (mutation& m) {
                    m.apply(make_sstables_to_delete_mutation(_group_id, this_shard_id(), replaced, received, next_raft_groups_row_timestamp()));
                    m.apply(make_replace_seals_mutation(_group_id, this_shard_id(), state.seals, state.promoted_seal));
                    m.apply(raft_groups_storage::make_truncate_record_mutation(_group_id, this_shard_id(), state.truncate));
                });
                row_written = true;
                co_await utils::get_local_injector().inject("sc_snapshot_transfer_after_row_write", utils::wait_for_message(5min));
            };
            // The switch in memory, in the same step as the tablet's sstables.
            auto update_snapshot_in_memory = [&] () noexcept {
                _persistence.replace_seals(std::move(state.seals), state.promoted_seal);
                _persistence.set_last_truncate(state.truncate);
            };
            // A retry may come after a resize which started since the fetch has replaced the
            // tablet: the data must not go to one of the new ones.
            check_not_resizing(snp.data.tablet_count);
            co_await _db.find_column_family(_table).replace_tablet_data_locally(_db, _group_id, snp.data.sstables,
                    std::move(update_snapshot_on_disk), std::move(update_snapshot_in_memory), replica::table::keep_sstables(state.optimized));
        } catch (...) {
            ex = std::current_exception();
        }
        if (ex && !row_written) {
            // The tablet has its data.
            if (!_as.abort_requested()) {
                logger.log(log_level::warn, rate_limit, "group {}: failed to replace the tablet's data with the snapshot at {}, retrying: {}",
                        _group_id, snp.descriptor.idx, ex);
            }
            co_return false;
        }
        // The group has the snapshot: once the row is written the swap doesn't fail.
        try {
            if (const auto& promoted = _persistence.promoted_seal()) {
                record_promoted_seal(_db.find_column_family(_table), _group_id, promoted->ts);
            }
            if (ex) {
                std::rethrow_exception(ex);
            }
            co_await store_sstables_to_delete({}, replaced);
        } catch (...) {
            // They stay on the list.
            logger.warn("group {}: failed to clean up the sstables replaced by the snapshot at {}: {}",
                    _group_id, snp.descriptor.idx, std::current_exception());
        }
        logger.info("group {}: {} the tablet's data with the snapshot at {}", _group_id,
                state.optimized ? "extended" : "replaced", snp.descriptor.idx);
        co_return true;
    }

    // FIXME: the transfer has to carry the group's metadata (resize markers) stored in system.raft_groups
    future<> transfer_snapshot(raft::server_id from_id, raft::snapshot_descriptor snp) override {
        return fetch_snapshot(from_id, std::move(snp));
    }
};

thread_local schema_store::column_mappings_cache schema_store::_column_mapping_cache(
        std::numeric_limits<size_t>::max(), 1h, logger);

future<schema_store::schema_entry> schema_store::get_schema(table_id table, table_schema_version schema_version) {
    if (utils::get_local_injector().enter("sc_state_machine_return_empty_schema")) {
        co_return schema_entry{nullptr, nullptr};
    }

    auto schema = local_schema_registry().get_or_null(schema_version);
    if (schema) {
        co_return schema_entry{std::move(schema), nullptr};
    }

    // `db.find_schema()` may throw `replica::no_such_column_family` if the table was already dropped.
    schema = _db.find_schema(table);
    // The column mapping may be already present in the cache from another call
    auto cm_ptr = _column_mapping_cache.find(schema_version);
    if (cm_ptr) {
        co_return schema_entry{std::move(schema), std::move(cm_ptr)};
    }

    // We may not find the column mapping if the mutation schema is newer than the present schema.
    // In this case, we should trigger the barrier to wait for the schema to be updated and then try again.
    auto cm_opt = co_await db::schema_tables::get_column_mapping_if_exists(_sys_ks, table, schema_version);
    if (!cm_opt) {
        co_return schema_entry{nullptr, nullptr};
    }

    cm_ptr = co_await _column_mapping_cache.get_ptr(schema_version, [cm = std::move(*cm_opt)](auto schema_version) -> future<column_mapping> {
        co_return std::move(cm);
    });
    co_return schema_entry{std::move(schema), std::move(cm_ptr)};
}

schema_store::schema_store(replica::database& db, db::system_keyspace& sys_ks, std::function<future<>()> barrier_trigger)
    : _db(db)
    , _sys_ks(sys_ks)
    , _barrier_trigger(std::move(barrier_trigger))
{
}

future<schema_ptr> schema_store::resolve_and_upgrade(frozen_mutation& m) {
    const auto schema_version = m.schema_version();

    auto it = _schema_mappings.find(schema_version);
    if (it == _schema_mappings.end()) {
        const auto table = m.column_family_id();
        auto [schema, cm_ptr] = co_await get_schema(table, schema_version);
        if (!schema) {
            if (const auto trigger = std::exchange(_barrier_trigger, nullptr)) {
                logger.debug("Table {} has no local schema version {}, running a group0 read barrier.",
                    table, schema_version);
                co_await trigger();
                std::tie(schema, cm_ptr) = co_await get_schema(table, schema_version);
                if (schema) {
                    logger.debug("Table {} has schema version {} after the group0 read barrier.", table, schema_version);
                }
            }
        }
        if (!schema) {
            // Old schema are TTLed after 10 days (see comment in `schema_applier::finalize_tables_and_views()`),
            // so this error theoretically may be triggered if a node is stuck longer than this.
            // But in practice we should do a snapshot much earlier, that's why `on_internal_error()` here.
            // And if the table or keyspace was already dropped, `no_such_column_family`
            // or `no_such_keyspace` will be thrown earlier.
            on_internal_error(logger, fmt::format("couldn't find schema for table {} and mutation schema version {}",
                    table, schema_version));
        }
        if (cm_ptr) {
            logger.trace("Upgrading mutations of table {} from schema version {} to {}.",
                table, schema_version, schema->version());
        }
        it = _schema_mappings.insert({schema_version, {std::move(schema), cm_ptr}}).first;
    }

    const auto& [schema, cm_ptr] = it->second;
    if (cm_ptr) {
        m = freeze(m.unfreeze_upgrading(schema, *cm_ptr));
    }
    co_return schema;
}

std::unique_ptr<raft_state_machine> make_state_machine(table_id table,
    raft::group_id gid,
    replica::database& db,
    service::migration_manager& mm,
    db::system_keyspace& sys_ks,
    netw::messaging_service& ms,
    raft_groups_storage& persistence,
    raft_resize_tracker& resize_tracker,
    lw_shared_ptr<state_machine_stats> stats)
{
    return std::make_unique<state_machine>(table, gid, db, mm, sys_ks, ms, persistence, resize_tracker, std::move(stats));
}

void record_promoted_seal(replica::table& table, raft::group_id gid, api::timestamp_type ts) {
    const auto time = gc_clock::time_point(std::chrono::duration_cast<gc_clock::duration>(std::chrono::microseconds(ts)));
    table.update_tablet_repair_time(gid, time);
}

future<> apply_truncate_command(replica::database& db, table_id table, raft::group_id gid,
        raft::index_t idx, const truncate_command& tc, truncate_record& record, db::rp_handle entry_ref) {
    if (record.last_truncate_request_id == tc.request_id && record.truncate_index != idx) {
        logger.debug("group {}: truncate of its data in table {} by request {} was already applied at index {}, skipping its retry at {}",
                gid, table, tc.request_id, record.truncate_index, idx);
        co_return;
    }
    logger.info("group {}: truncating its data in table {} at {} by request {}, index {}",
            gid, table, tc.truncated_at, tc.request_id, idx);
    // By the group id and not by a tablet id: the group may be a child of a resize, or have
    // lived through one, and then its data is not where the tablet id it started with points.
    co_await db.find_column_family(table).truncate_tablet_locally(db, gid);
    record = truncate_record{.truncated_at = tc.truncated_at, .last_truncate_request_id = tc.request_id, .truncate_index = idx};
    co_await utils::get_local_injector().inject("truncate_apply_before_record", utils::wait_for_message(5min));
    auto m = raft_groups_storage::make_truncate_record_mutation(gid, this_shard_id(), record);
    co_await db.apply_in_memory(m, m.schema()->table(), std::move(entry_ref), db::no_timeout);
}

namespace detail {

raft_command deserialize_raft_command(const raft::log_entry_ptr& entry) {
    const auto& cmd = std::get<raft::command>(entry->data);
    auto is = ser::as_input_stream(cmd);
    return ser::deserialize(is, std::type_identity<raft_command>());
}

} // namespace detail
}; // namespace service::strong_consistency

auto fmt::formatter<service::strong_consistency::resize_marker_kind>::format(service::strong_consistency::resize_marker_kind kind,
        fmt::format_context& ctx) const -> decltype(ctx.out()) {
    using enum service::strong_consistency::resize_marker_kind;
    std::string_view name;
    switch (kind) {
    case start_resize: name = "start_resize"; break;
    case end_resize: name = "end_resize"; break;
    }
    return fmt::formatter<string_view>::format(name, ctx);
}
