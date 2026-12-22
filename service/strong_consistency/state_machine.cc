/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */

#include <seastar/core/abort_source.hh>
#include <seastar/core/shard_id.hh>
#include <seastar/core/on_internal_error.hh>
#include "state_machine.hh"
#include "cql3/query_processor.hh"
#include "cql3/untyped_result_set.hh"
#include "db/config.hh"
#include "db/schema_tables.hh"
#include "mutation/frozen_mutation.hh"
#include "serializer_impl.hh"
#include "idl/strong_consistency/state_machine.dist.hh"
#include "idl/strong_consistency/state_machine.dist.impl.hh"
#include "replica/database.hh"
#include "service/migration_manager.hh"
#include "db/system_keyspace.hh"
#include "utils/error_injection.hh"
#include "service/strong_consistency/raft_commitlog.hh"
#include "service/strong_consistency/raft_groups_storage.hh"
#include "service/strong_consistency/raft_resize_tracker.hh"
#include "utils/latency.hh"
#include "utils/exponential_backoff_retry.hh"
#include "utils/UUID_gen.hh"

using namespace std::chrono_literals;

namespace service::strong_consistency {

static logging::logger logger("sc_state_machine");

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
    locator::global_tablet_id _tablet;
    raft::group_id _group_id;
    replica::database& _db;
    service::migration_manager& _mm;
    db::system_keyspace& _sys_ks;
    raft_groups_storage& _persistence;
    raft_resize_tracker& _resize_tracker;
    lw_shared_ptr<state_machine_stats> _stats;

    abort_source _as;

    // The schema_changed the writes are applied under: the last one applied or, until one
    // is, the last one the group's row lists.
    std::optional<schema_changed> _announced;
    // Whether wait_for_announced_schema() has returned for _announced.
    bool _announced_reached = false;

    future<> trigger_group0_barrier() {
        ++_stats->schema_barrier_waits;
        if (utils::get_local_injector().enter("disable_raft_drop_append_entries_for_specified_group")) {
            utils::get_local_injector().disable("raft_drop_incoming_append_entries_for_specified_group");
        }
        logger.debug("apply(): waiting for the group0 barrier for tablet {}, group_id={}", _tablet, _group_id);
        co_await wait_for_group0_barrier();
    }

    // Whether the table in memory is the one the schema tables hold.
    future<bool> table_schema_is_persisted() {
        static const auto version_cql = format("SELECT version FROM {}.{} WHERE keyspace_name = ? AND table_name = ?",
                db::schema_tables::NAME, db::schema_tables::SCYLLA_TABLES);
        const auto schema = _db.find_schema(_tablet.table);
        const auto rows = co_await _sys_ks.query_processor().execute_internal(version_cql,
                {schema->ks_name(), schema->cf_name()}, cql3::query_processor::cache_internal::yes);
        // The table as it is now: it may have changed during the read.
        co_return !rows->empty()
                && rows->one().get_opt<utils::UUID>("version") == _db.find_schema(_tablet.table)->version().uuid();
    }

    // Returns once the writes under _announced may be applied: the node has durably reached
    // the announced group0 schema version, and the table's schema is no older than the
    // announced version. See "Schema versions in the log" in docs/dev/strong_consistency.md.
    future<> wait_for_announced_schema() {
        // The injection stands for a node that has not reached the announced group0 schema version.
        if (!utils::get_local_injector().enter("sc_state_machine_return_empty_schema")
                && group0_schema_version_reached(co_await db::schema_tables::get_group0_schema_version(_sys_ks), *_announced)) {
            // The schema tables are no older than the announced version now, but the table in
            // memory may lag them: a schema change writes the schema tables, and the group0
            // schema version last (migration_manager::announce()), before it changes the table.
            if (_db.find_schema(_tablet.table)->version() == _announced->version || co_await table_schema_is_persisted()) {
                co_return;
            }
        }
        co_await trigger_group0_barrier();
    }

public:
    state_machine(locator::global_tablet_id tablet,
        raft::group_id gid,
        replica::database& db,
        service::migration_manager& mm,
        db::system_keyspace& sys_ks,
        raft_groups_storage& persistence,
        raft_resize_tracker& resize_tracker,
        lw_shared_ptr<state_machine_stats> stats)
        : _tablet(tablet)
        , _group_id(gid)
        , _db(db)
        , _mm(mm)
        , _sys_ks(sys_ks)
        , _persistence(persistence)
        , _resize_tracker(resize_tracker)
        , _stats(std::move(stats))
    {
    }

    // Report a batch as applied when it never will be, because its table is
    // gone. A record is released only once its last command applies,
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
                logger.log(log_level::warn, rate_limit, "apply(): the group0 barrier for tablet {}, group_id={} failed, retrying: {}",
                    _tablet, _group_id, std::current_exception());
            }
            co_await backoff.retry(_as);
        }
    }

    future<> apply(raft::log_entry_ptr_list command) override {
        static thread_local logging::logger::rate_limit rate_limit(std::chrono::seconds(10));
        try {
            co_await utils::get_local_injector().inject("strong_consistency_state_machine_wait_before_apply", utils::wait_for_message(20min));
            logger.trace("Tablet {}, raft group {}, applies {} entries, indexes {} to {}.",
                _tablet, _group_id, command.size(), command.front()->idx, command.back()->idx);
            if (!_announced) {
                _announced = _persistence.persisted_schema_changed();
            }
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
                    auto record = co_await raft_groups_storage::load_truncate_record(
                            _sys_ks.query_processor(), _group_id, this_shard_id());
                    // Taken after the read above, which yields. The record goes to the
                    // system.raft_groups memtable with this reference.
                    co_await apply_truncate_command(_db, _tablet, _group_id, command[i]->idx, *tc, record,
                            _persistence.pin_raft_groups_for_apply(command[i]->idx));
                    _persistence.note_applied(command[i]->idx);
                    continue;
                }
                if (auto* changed = std::get_if<schema_changed>(&cmd.change)) {
                    // A new term announces the version in effect again, which changes nothing.
                    if (!_announced || _announced->version != changed->version) {
                        logger.debug("apply(): group {} switches to schema version {}", _group_id, changed->version);
                        // Before note_applied(), whose release may persist the announcement.
                        _persistence.note_schema_changed(command[i]->idx, *changed);
                        _announced = std::move(*changed);
                        _announced_reached = false;
                    }
                    _persistence.note_applied(command[i]->idx);
                    continue;
                }
                auto& mut = std::get<write_mutation>(cmd.change).mutation;
                if (!_announced || _announced->version != mut.schema_version()) {
                    // Throws if the table was dropped, which discards the batch, see the catch
                    // arms below. A batch discarded that way may have held the schema_changed
                    // of this write.
                    (void)_db.find_schema(_tablet.table);
                    const auto in_effect = _announced ? fmt::to_string(_announced->version) : "none";
                    // Commitlog replay skips such a write under the same option.
                    if (_db.get_config().strongly_consistent_tables_start_on_damaged_commitlog()) {
                        logger.warn("tablet {}, group {}: skipping the write at index {}, of schema version {} while the "
                            "schema_changed in effect announces {}, because "
                            "strongly_consistent_tables_start_on_damaged_commitlog is set",
                            _tablet, _group_id, command[i]->idx, mut.schema_version(), in_effect);
                        _persistence.note_applied(command[i]->idx);
                        continue;
                    }
                    on_internal_error(logger, fmt::format("tablet {}, group {}: the write at index {} has schema version {}, "
                        "but the schema_changed in effect announces {}",
                        _tablet, _group_id, command[i]->idx, mut.schema_version(), in_effect));
                }
                if (!_announced_reached) {
                    co_await wait_for_announced_schema();
                    _announced_reached = true;
                }
                auto schema = upgrade_to_table_schema(_db, *_announced, mut);
                // Taken after the wait above, which may yield on the group0 barrier.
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
                _persistence.note_applied(command[i]->idx);
            }
        } catch (replica::no_such_column_family&) {
            // If the table doesn't exist, it means it was already dropped.
            // This cannot happen if the table wasn't created yet on the node
            // because the state machine is created only after the table is created
            // (see `schema_applier::commit_on_shard()` and `storage_service::commit_token_metadata_change()`).
            // In this case, we should just ignore mutations without throwing an error.
            logger.log(log_level::warn, rate_limit, "apply(): table {} was already dropped, ignoring mutations", _tablet.table);
            note_batch_discarded(command);
        } catch (const abort_requested_exception& ex) {
            // The exception can be thrown by the group0 barrier.
            // It means that the Raft group is being removed.
            //
            // No note_batch_discarded() here, unlike the arm above. abort() is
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
            logger.debug("apply(): execution for tablet {}, group_id={} aborted due to: {}",
                _tablet, _group_id, ex);
            throw;
        }
         catch (...) {
            // Nested, so that the Raft server can still tell what the error is.
            std::throw_with_nested(std::runtime_error(::format(
                "tablet {}, group id {}: error while applying mutations of entries {} to {}",
                _tablet, _group_id, command.front()->idx, command.back()->idx)));
        }
    }

    future<raft::snapshot_id> take_snapshot() override {
        // Until snapshot transfer is fully implemented, return a fake ID
        // and don't actually do anything. As long as we don't do snapshot
        // transfers (attempting to do that throws an exception), we should
        // be safe.
        return make_ready_future<raft::snapshot_id>(raft::snapshot_id(utils::make_random_uuid()));
    }

    void drop_snapshot(raft::snapshot_id id) override {
        // Taking a snapshot is a no-op, so dropping a snapshot is also a no-op.
        (void) id;
    }

    future<> load_snapshot(raft::snapshot_id id) override {
        return make_ready_future<>();
    }

    future<> abort() override {
        logger.debug("abort(): Aborting state machine for group {}", _group_id);
        _as.request_abort();
        return make_ready_future<>();
    }

    // FIXME: once implemented, the transfer has to carry the group's metadata (resize markers,
    // schema_changes) stored in system.raft_groups
    future<> transfer_snapshot(raft::server_id from_id, raft::snapshot_descriptor snp) override {
        throw std::runtime_error("transfer_snapshot() not implemented");
    }
};

bool group0_schema_version_reached(table_schema_version local, const schema_changed& announced) {
    return utils::UUID_gen::micros_timestamp(local.uuid())
            >= utils::UUID_gen::micros_timestamp(announced.group0_schema_version.uuid());
}

schema_ptr upgrade_to_table_schema(replica::database& db, const schema_changed& announced, frozen_mutation& m) {
    // `db.find_schema()` may throw `replica::no_such_column_family` if the table was already dropped.
    auto schema = db.find_schema(m.column_family_id());
    if (schema->version() != announced.version) {
        logger.trace("Upgrading writes of table {} from schema version {} to {}.",
                m.column_family_id(), announced.version, schema->version());
        m = freeze(m.unfreeze_upgrading(schema, announced.mapping));
    }
    return schema;
}

std::unique_ptr<raft_state_machine> make_state_machine(locator::global_tablet_id tablet,
    raft::group_id gid,
    replica::database& db,
    service::migration_manager& mm,
    db::system_keyspace& sys_ks,
    raft_groups_storage& persistence,
    raft_resize_tracker& resize_tracker,
    lw_shared_ptr<state_machine_stats> stats)
{
    return std::make_unique<state_machine>(tablet, gid, db, mm, sys_ks, persistence, resize_tracker, std::move(stats));
}

future<> apply_truncate_command(replica::database& db, locator::global_tablet_id tablet, raft::group_id gid,
        raft::index_t idx, const truncate_command& tc, truncate_record& record, db::rp_handle entry_ref) {
    if (record.last_truncate_request_id == tc.request_id && record.truncate_index != idx) {
        logger.debug("group {}: truncate of tablet {} by request {} was already applied at index {}, skipping its retry at {}",
                gid, tablet, tc.request_id, record.truncate_index, idx);
        co_return;
    }
    logger.info("group {}: truncating tablet {} at {} by request {}, index {}",
            gid, tablet, tc.truncated_at, tc.request_id, idx);
    co_await db.find_column_family(tablet.table).truncate_tablet_locally(db, tablet.tablet);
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
