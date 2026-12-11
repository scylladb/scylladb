/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#include "service/strong_consistency/raft_groups_storage.hh"

#include "cql3/untyped_result_set.hh"
#include "db/system_keyspace.hh"
#include "types/list.hh"
#include "types/tuple.hh"
#include "raft/raft.hh"
#include "replica/database.hh"
#include "utils/UUID.hh"
#include "utils/UUID_gen.hh"
#include "utils/error_injection.hh"
#include "utils/log.hh"

#include "serializer.hh"
#include "idl/raft_storage.dist.hh"
#include "serializer_impl.hh"
#include "idl/raft_storage.dist.impl.hh"

#include "cql3/query_processor.hh"

#include <seastar/core/coroutine.hh>
#include <seastar/util/defer.hh>

namespace service::strong_consistency {

logging::logger rgslog("raft_groups_storage");

namespace {

// Serialize a raft::configuration for the system.raft_groups snapshot_config
// cell, using the IDL serializer the log entries' data variant already uses
// (idl/raft_storage.idl.hh).
bytes serialize_config(const raft::configuration& config) {
    bytes_ostream out;
    ser::serialize(out, config);
    return bytes(out.linearize());
}

raft::configuration deserialize_config(const bytes& blob) {
    auto in = ser::as_input_stream(blob);
    return ser::deserialize(in, std::type_identity<raft::configuration>());
}

// The element type of truncations_type(); make_tablet_raft_groups_schema() spells
// the same triple for the column, and a mismatch shows up on the first row read.
// thread_local: data_type is a seastar::shared_ptr with a non-atomic reference
// count, so shards must not share one instance.
data_type truncation_tuple_type() {
    static thread_local const data_type type =
            tuple_type_impl::get_instance({long_type, long_type, long_type});
    return type;
}

// Frozen list of (segment_id, from, to) tuples: a frozen collection is one
// cell, and a mutation sets one cell directly.
data_type truncations_type() {
    static thread_local const data_type type =
            list_type_impl::get_instance(truncation_tuple_type(), false);
    return type;
}

data_value serialize_truncations(const std::vector<truncation_record>& truncations) {
    const auto element = truncation_tuple_type();
    std::vector<data_value> values;
    values.reserve(truncations.size());
    for (const auto& truncation : truncations) {
        values.push_back(make_tuple_value(element, tuple_type_impl::native_type{
                data_value(int64_t(truncation.segment)),
                data_value(int64_t(truncation.from.value())),
                data_value(int64_t(truncation.to.value()))}));
    }
    return make_list_value(truncations_type(), std::move(values));
}

std::vector<truncation_record> deserialize_truncations(const managed_bytes_view& blob) {
    std::vector<truncation_record> ret;
    const auto truncation_list = value_cast<list_type_impl::native_type>(
            truncations_type()->deserialize(blob));
    ret.reserve(truncation_list.size());
    for (const auto& element : truncation_list) {
        const auto& fields = value_cast<tuple_type_impl::native_type>(element);
        ret.push_back(truncation_record{
                .segment = db::segment_id_type(value_cast<int64_t>(fields[0])),
                .from = raft::index_t(value_cast<int64_t>(fields[1])),
                .to = raft::index_t(value_cast<int64_t>(fields[2]))});
    }
    return ret;
}

// Sets the truncate record's cells on `row_mutation` and moves `record.written_at` to their
// timestamp. The timestamp is above the previous written_at and uses this node's clock, like
// the rest of the row, so erase_persisted_state() overrides the cells.
void set_truncate_cells(mutation& row_mutation, truncate_record& record) {
    // No clustering key: the whole row is one clustered row at the empty key.
    const auto ckey = clustering_key::make_empty();
    const auto timestamp = std::max(api::new_timestamp(), record.written_at + 1);
    record.written_at = timestamp;
    row_mutation.set_clustered_cell(ckey, "truncated_at", data_value(int64_t(record.truncated_at)), timestamp);
    row_mutation.set_clustered_cell(ckey, "last_truncate_request_id", data_value(record.last_truncate_request_id), timestamp);
    row_mutation.set_clustered_cell(ckey, "truncate_index", data_value(int64_t(record.truncate_index.value())), timestamp);
}

} // namespace

raft_groups_storage::raft_groups_storage(cql3::query_processor& qp, replica::database& db, raft::group_id gid,
        raft::server_id server_id, shard_id shard, db::commitlog& commit_log, table_id target_table_id,
        replayed_data_per_group replayed_data, flush_request_fn request_flush)
    : _group_id(std::move(gid))
    , _server_id(std::move(server_id))
    , _qp(qp)
    , _db(db)
    , _raft_groups_table_id(db::system_keyspace::raft_groups()->id())
    , _target_table_id(target_table_id)
    , _request_flush(std::move(request_flush))
    , _raft_commitlog(_group_id, commit_log, target_table_id, _raft_groups_table_id, std::move(replayed_data))
{
    rgslog.trace("Creating raft_groups_storage for group_id={}, server_id={}, shard={}", _group_id, _server_id, shard);
    if (shard > std::numeric_limits<int16_t>::max()) {
        // The shard should fit in int16_t since that's the column type (smallint) we use in the Raft tables
        on_internal_error(rgslog, fmt::format("Shard value {} exceeds maximum allowed {}", shard, std::numeric_limits<int16_t>::max()));
    }
    _shard = static_cast<uint16_t>(shard);
}

future<> raft_groups_storage::store_term_and_vote(raft::term_t term, raft::server_id vote) {
    rgslog.debug("Raft group {} on shard {} stores term {} and vote {}.", _group_id, _shard, term, vote);
    static const auto store_cql = format("INSERT INTO system.{} (shard, group_id, vote_term, vote) VALUES (?, ?, ?, ?)",
        db::system_keyspace::RAFT_GROUPS);
    return _qp.execute_internal(
        store_cql,
        {int16_t(_shard), _group_id.id, int64_t(term.value()), vote.id}, cql3::query_processor::cache_internal::yes).discard_result();
}

future<std::pair<raft::term_t, raft::server_id>> raft_groups_storage::load_term_and_vote() {
    static const auto load_cql = format("SELECT vote_term, vote FROM system.{} WHERE shard = ? AND group_id = ? LIMIT 1", db::system_keyspace::RAFT_GROUPS);
    ::shared_ptr<cql3::untyped_result_set> rs = co_await _qp.execute_internal(load_cql, {int16_t(_shard), _group_id.id}, cql3::query_processor::cache_internal::yes);
    if (rs->empty()) {
        rgslog.debug("Raft group {} on shard {} has no persisted term and vote.", _group_id, _shard);
        co_return std::pair(raft::term_t(), raft::server_id());
    }
    const auto& static_row = rs->one();
    raft::term_t vote_term = raft::term_t(static_row.get_or<int64_t>("vote_term", raft::term_t{}.value()));
    raft::server_id vote{static_row.get_or<utils::UUID>("vote", raft::server_id{}.id)};
    rgslog.debug("Raft group {} on shard {} loaded term {} and vote {}.", _group_id, _shard, vote_term, vote);
    co_return std::pair(vote_term, vote);
}

future<> raft_groups_storage::store_commit_idx(raft::index_t idx) {
    // No IO: the commit index reaches the row through the record releases, and
    // after a crash through the commit_idx in the batch headers.
    _commit_index = idx;
    maybe_release();
    return make_ready_future<>();
}

future<raft::index_t> raft_groups_storage::load_commit_idx() {
    return load_commit_idx(_qp, _group_id, _shard);
}

future<raft::index_t> raft_groups_storage::load_commit_idx(cql3::query_processor& qp, raft::group_id gid, shard_id shard) {
    co_return (co_await load_commit_idx_if_persisted(qp, gid, shard)).value_or(raft::index_t(0));
}

future<std::optional<raft::index_t>> raft_groups_storage::load_commit_idx_if_persisted(cql3::query_processor& qp,
        raft::group_id gid, shard_id shard) {
    // An empty result means the partition isn't there at all. A partition that exists but
    // has no index yet still comes back as one row, with the column unset, which is what
    // separates "nothing persisted" from "persisted, nothing committed yet".
    //
    // snapshot_idx is a safe commit index: a record is released only once every index it
    // covers is committed. snapshot_idx is usually behind what the group had committed
    // when it stopped.
    static const auto load_cql = format("SELECT snapshot_idx FROM system.{} WHERE shard = ? AND group_id = ? LIMIT 1", db::system_keyspace::RAFT_GROUPS);
    ::shared_ptr<cql3::untyped_result_set> rs = co_await qp.execute_internal(load_cql, {int16_t(shard), gid.id}, cql3::query_processor::cache_internal::yes);
    if (rs->empty()) {
        co_return std::nullopt;
    }
    co_return raft::index_t(rs->one().get_or<int64_t>("snapshot_idx", raft::index_t{}.value()));
}

future<> raft_groups_storage::erase_persisted_state(cql3::query_processor& qp, raft::group_id gid, shard_id shard,
        api::timestamp_type max_marker_timestamp) {
    // One row holds everything this shard persists about the group, so the erase is one
    // statement and cannot be left half done. Afterwards the group reads as never
    // bootstrapped, so start_raft_group() bootstraps it afresh if this shard ever hosts
    // it again.
    static const auto delete_group_cql = format("DELETE FROM system.{} USING TIMESTAMP ? WHERE shard = ? AND group_id = ?",
        db::system_keyspace::RAFT_GROUPS);
    const auto group_timestamp = std::max(api::new_timestamp(), max_marker_timestamp + 1);
    co_await qp.execute_internal(delete_group_cql, {group_timestamp, int16_t(shard), gid.id}, cql3::query_processor::cache_internal::yes);

    rgslog.info("erase_persisted_state: erased the persisted raft state of group {} on shard {}", gid, shard);
}

future<utils::chunked_vector<raft_groups_storage::group_boot_state>> raft_groups_storage::load_group_boot_states(
        cql3::query_processor& qp, shard_id shard) {
    static const auto load_cql = format("SELECT group_id, WRITETIME(start_resize) AS start_ts, WRITETIME(end_resize) AS end_ts "
            "FROM system.{} WHERE shard = ? ALLOW FILTERING",
            db::system_keyspace::RAFT_GROUPS);
    const auto rows = co_await qp.execute_internal(load_cql, {int16_t(shard)}, cql3::query_processor::cache_internal::yes);
    utils::chunked_vector<group_boot_state> ret;
    ret.reserve(rows->size());
    for (const auto& row : *rows) {
        ret.push_back(group_boot_state{
            .group_id = raft::group_id{row.get_as<utils::UUID>("group_id")},
            .start_resize_timestamp = row.get_opt<api::timestamp_type>("start_ts"),
            .end_resize_timestamp = row.get_opt<api::timestamp_type>("end_ts"),
        });
    }
    co_return ret;
}

future<truncate_record> raft_groups_storage::load_truncate_record(cql3::query_processor& qp, raft::group_id gid, shard_id shard) {
    co_return (co_await load_descriptor(qp, gid, shard)).truncate;
}

future<> raft_groups_storage::store_truncate_record(replica::database& db, raft::group_id gid, shard_id shard,
        truncate_record& record) {
    auto& cf = db.find_column_family(db::system_keyspace::raft_groups()->id());
    auto s = cf.schema();
    mutation m(s, partition_key::from_exploded(*s, {short_type->decompose(int16_t(shard)), timeuuid_type->decompose(gid.id)}));
    set_truncate_cells(m, record);
    co_await db.apply(s, freeze(m), tracing::trace_state_ptr(), db::commitlog_force_sync::yes, db::no_timeout);
}

future<raft::log_entries> raft_groups_storage::load_log() {
    return make_ready_future<raft::log_entries>(_raft_commitlog.load_log());
}

future<raft::snapshot_descriptor> raft_groups_storage::load_snapshot_descriptor() {
    // The whole descriptor is in the group's own row: one read, and the index,
    // the term and the configuration were always written together.
    static const auto load_cql = format(
            "SELECT snapshot_idx, snapshot_term, snapshot_config, truncations FROM system.{} "
            "WHERE shard = ? AND group_id = ? LIMIT 1",
            db::system_keyspace::RAFT_GROUPS);
    ::shared_ptr<cql3::untyped_result_set> result = co_await _qp.execute_internal(load_cql,
            {int16_t(_shard), _group_id.id}, cql3::query_processor::cache_internal::yes);
    if (result->empty() || !result->one().has("snapshot_idx")) {
        // No descriptor yet; groups_manager will bootstrap() the group.
        rgslog.debug("Raft group {} on shard {} has no snapshot.", _group_id, _shard);
        co_return raft::snapshot_descriptor();
    }
    const auto& row = result->one();
    raft::snapshot_descriptor snap{
        .idx = raft::index_t(row.get_or<int64_t>("snapshot_idx", 0)),
        .term = raft::term_t(row.get_or<int64_t>("snapshot_term", 0)),
        // Synthesized, not persisted: raft only checks that an id is set before
        // calling the state machine's load_snapshot(), a no-op here.
        .id = raft::snapshot_id(utils::make_random_uuid()),
    };
    if (row.has("snapshot_config")) {
        snap.config = deserialize_config(row.get_blob_unfragmented("snapshot_config"));
    }

    // Called twice before the group starts: groups_manager reads the descriptor
    // to decide whether to bootstrap, raft::server reads it again as it starts.
    // The seeding below must stay idempotent.
    _snapshot_config = snap.config;
    if (row.has("truncations")) {
        // The row already holds this, so the first release need not rewrite it.
        _persisted_truncations = deserialize_truncations(row.get_view("truncations"));
        _raft_commitlog.seed_truncations(_persisted_truncations);
    }
    _commit_index = std::max(_commit_index, snap.idx);
    _apply_index = std::max(_apply_index, snap.idx);
    _descriptor_index = std::max(_descriptor_index, snap.idx);
    rgslog.debug("loaded descriptor for group_id={}: idx={}, term={}, truncations={}",
            _group_id, snap.idx, snap.term, _raft_commitlog.truncations().size());
    co_return snap;
}

future<> raft_groups_storage::store_snapshot_descriptor(const raft::snapshot_descriptor& snap, size_t preserve_log_entries) {
    // Raft takes a local snapshot at its applied index, and reports the commit index here
    // before it applies the entries. It accepts a received one only above its commit index.
    if (snap.idx <= _commit_index) {
        return make_ready_future<>();
    }
    return store_received_snapshot_descriptor(snap);
}

future<> raft_groups_storage::store_received_snapshot_descriptor(const raft::snapshot_descriptor& snap) {
    std::optional<truncate_record> truncate;
    if (auto announced = _transferred_snapshots.extract(snap.id)) {
        truncate = std::move(announced.mapped());
    } else {
        rgslog.warn("group_id={}: snapshot {} at idx={} was received without an announcement, "
                "storing it without a truncate record", _group_id, snap.id, snap.idx);
    }
    if (truncate && truncate->truncate_index > snap.idx) {
        // The row's truncate_index must stay within the locally stored log, or the next
        // replay refuses to boot. The state machine stores it when it applies that index.
        rgslog.debug("group_id={}: the truncate record at idx={} is above snapshot idx={}, not stored with it",
                _group_id, truncate->truncate_index, snap.idx);
        truncate.reset();
    }

    // Releases covered by a received snapshot write nothing, so this write also prunes the
    // records of removed segments, as write_descriptor_and_purge_stale_truncations() does.
    _raft_commitlog.purge_stale_truncations();
    // Copies at or below a previous received snapshot are already covered by its records.
    const size_t added_truncations = _raft_commitlog.add_truncations_for_snapshot(
            std::max(_apply_index, _descriptor_index), snap.idx);
    // If the write fails, drop the added truncation records: the row does not hold them, and
    // a later release would persist them under the old floor.
    auto undo_on_failure = defer([this, added_truncations] () noexcept {
        _storing_received_descriptor = false;
        try {
            _raft_commitlog.drop_newest_truncations(added_truncations);
        } catch (...) {
            // on_internal_error() logged the broken count. The caller gets the original error.
        }
    });
    _storing_received_descriptor = true;
    const auto& truncations = _raft_commitlog.truncations();
    const bool rewrite_truncations = truncations != _persisted_truncations;
    // Copied before the write: the list can change while the write is in flight, and
    // _persisted_truncations must match what the row holds.
    std::vector<truncation_record> written_truncations;
    if (rewrite_truncations) {
        written_truncations = truncations;
    }
    // Orders the descriptor above every earlier release. Later releases take higher
    // timestamps still.
    _last_row_timestamp = std::max(api::new_timestamp(), _last_row_timestamp + 1);
    auto descriptor = make_descriptor_mutation(snap.idx, snap.term, snap.config, _last_row_timestamp, rewrite_truncations);
    if (truncate) {
        // Until on_snapshot_loaded() hands _stored_snapshot_truncate to the state machine, its
        // written_at is the newest one in the row. The new cells must be stamped above it.
        if (_stored_snapshot_truncate) {
            truncate->written_at = std::max(truncate->written_at, _stored_snapshot_truncate->written_at);
        }
        set_truncate_cells(descriptor, *truncate);
    }

    // Synced before raft writes the entries above the snapshot, like store_truncate_record().
    co_await _db.apply(descriptor.schema(), freeze(descriptor), tracing::trace_state_ptr(),
            db::commitlog_force_sync::yes, db::no_timeout);
    undo_on_failure.cancel();
    _storing_received_descriptor = false;

    _descriptor_index = snap.idx;
    _snapshot_config = snap.config;
    if (rewrite_truncations) {
        _persisted_truncations = std::move(written_truncations);
    }
    // The snapshot's index is committed. _apply_index waits for on_snapshot_loaded(): until
    // the applier loads it, apply() may still pin records below it.
    _commit_index = std::max(_commit_index, snap.idx);
    if (truncate) {
        _stored_snapshot_truncate = std::move(truncate);
    }
    rgslog.info("group_id={}: stored snapshot {} received from the leader: idx={}, term={}, truncations={}{}",
            _group_id, snap.id, snap.idx, snap.term, _raft_commitlog.truncations().size(),
            _stored_snapshot_truncate ? fmt::format(", truncate_index={}", _stored_snapshot_truncate->truncate_index) : "");
    // Retry the releases skipped while the write was in flight.
    maybe_release();

    co_await utils::get_local_injector().inject("sc_store_received_snapshot_after_descriptor",
            utils::wait_for_message(std::chrono::minutes(5)));
}

void raft_groups_storage::note_transferred_snapshot(raft::snapshot_id id, std::optional<truncate_record> truncate) {
    _transferred_snapshots.insert_or_assign(id, std::move(truncate));
}

void raft_groups_storage::forget_transferred_snapshot(raft::snapshot_id id) {
    _transferred_snapshots.erase(id);
}

std::optional<truncate_record> raft_groups_storage::on_snapshot_loaded() {
    // Called from the applier fiber, outside apply(), so no batch at or below the
    // snapshot still needs a record to pin.
    _commit_index = std::max(_commit_index, _descriptor_index);
    _apply_index = std::max(_apply_index, _descriptor_index);
    maybe_release();
    return std::exchange(_stored_snapshot_truncate, std::nullopt);
}

future<> raft_groups_storage::store_log_entries(const std::vector<raft::log_entry_ptr>& entries) {
    return _raft_commitlog.store_log_entries(entries, _commit_index);
}

future<> raft_groups_storage::truncate_log(raft::index_t idx) {
    _raft_commitlog.truncate_log(idx);
    return make_ready_future<>();
}

future<> raft_groups_storage::abort() {
    return make_ready_future<>();
}

db::rp_handle raft_groups_storage::pin_target_table_for_apply(raft::index_t idx) {
    // An earlier release may have failed on memtable pressure, leaving a record at the
    // front that should be gone. Retry here so a transient failure holds the segment
    // for as little time as possible. The pin below succeeds whether or not the retry
    // frees the record, because raft_commitlog::pin_target_table_for_apply() searches the queue.
    maybe_release();
    return _raft_commitlog.pin_target_table_for_apply(idx);
}

db::rp_handle raft_groups_storage::pin_raft_groups_for_apply(raft::index_t idx) {
    // Retried for the same reason as in pin_target_table_for_apply().
    maybe_release();
    return _raft_commitlog.pin_raft_groups_for_apply(idx);
}

void raft_groups_storage::note_applied(raft::index_t idx) {
    _apply_index = std::max(_apply_index, idx);
    maybe_release();
}

void raft_groups_storage::release_all() {
    // Compute before dropping the references: the queue says which
    // segments need the flush. Request after, so the references are gone when
    // the flush completes and the segment can go clean.
    const std::optional<db::replay_position> pos = _raft_commitlog.flush_position_for_release_all();
    _raft_commitlog.release_all();
    if (!pos || !_request_flush) {
        return;
    }
    try {
        _request_flush(_target_table_id, *pos);
    } catch (...) {
        rgslog.warn("group_id={}: flush request while giving up the segments failed, "
                "they stay on disk: {}", _group_id, std::current_exception());
    }
}

void raft_groups_storage::mark_segment_closed(db::replay_position pos) {
    _raft_commitlog.mark_segment_closed(pos);
    maybe_release();
}

void raft_groups_storage::maybe_release() {
    if (_storing_received_descriptor) {
        // store_received_snapshot_descriptor() calls maybe_release() again once the write landed.
        return;
    }
    while (auto* record = _raft_commitlog.front_releasable(_commit_index, _apply_index)) {
        // Read before the write and the pop, both of which invalidate `record`.
        // The commitlog asks a closed segment's dirty tables to flush once, in a round
        // run on disk pressure or data lifetime (see raft_commitlog::closed_up_to).
        const bool flush_round_already_ran = record->pin_table.rp() <= _raft_commitlog.closed_up_to();
        const db::segment_id_type segment = record->segment();
        // No command means apply() got no reference into this segment, so after
        // the pop the tablet table holds nothing of this group's.
        const bool has_commands = record->last_cmd().has_value();

        // A received snapshot's descriptor already covers the record, and writing the
        // record's own would move snapshot_idx back.
        if (record->max_index > _descriptor_index) {
            try {
                write_descriptor_and_purge_stale_truncations(*record);
            } catch (...) {
                // The write logged the failure and left the record in place for a retry.
                // Raft is not told: the entries are already in the commitlog, so a
                // descriptor that did not land is not a failed log write, and raft treats
                // a throw on the persistence path as fatal. Return: the front record has
                // not moved, so the loop cannot advance.
                return;
            }
        }
        _raft_commitlog.pop_released();

        if (!flush_round_already_ran) {
            // The round is still ahead, and both tables are dirty in this
            // segment, so that one round covers every insertion the segment will get.
            continue;
        }
        if (!_request_flush) {
            // Empty only in the tests that do not check the requests; groups_manager
            // always passes a callback. This segment's round has passed and a segment
            // gets a single round, so skipping the request leaves the segment dirty
            // until something else flushes the tablet table and system.raft_groups.
            continue;
        }
        // The start of the next segment: a replay position above everything written in
        // this one, so the table cannot skip the request (see flush_request_fn).
        const auto pos = db::replay_position(segment + 1, 0);
        try {
            if (has_commands) {
                _request_flush(_target_table_id, pos);
            }
            _request_flush(_raft_groups_table_id, pos);
        } catch (...) {
            // Swallowed: a throw abandons the loop, leaving the records behind this
            // record unreleased, and raft treats an exception on the persistence path as
            // fatal. A lost request only leaves the segment on disk.
            rgslog.warn("group_id={}: flush request for segment {} failed, it stays on disk: {}",
                    _group_id, segment, std::current_exception());
        }
    }
}

void raft_groups_storage::write_descriptor_and_purge_stale_truncations(segment_record& record) {
    // Remove truncation records for segments that no longer exist, so replay does not
    // need them. Pruned here because the write below persists the truncation history.
    _raft_commitlog.purge_stale_truncations();
    // A record carrying no configuration of its own re-persists the current one:
    // the descriptor is written whole, and a group's membership stays known even
    // when the last segment held no configuration entry. A configuration at or below a
    // received snapshot's index is older than the snapshot's own.
    if (auto last_configuration = record.last_conf(); last_configuration && last_configuration->first > _descriptor_index) {
        _snapshot_config = std::move(last_configuration->second);
    }

    // Strictly increasing per group; see _last_row_timestamp. The CQL writers of this
    // row use a clock of their own, so under a backwards clock step a CQL write and a
    // release can order wrongly against each other, including an erase that loses to
    // surviving descriptor cells. Closing the race needs the tombstone to derive its
    // timestamp from the row itself (the fence design's rule 2).
    _last_row_timestamp = std::max(api::new_timestamp(), _last_row_timestamp + 1);
    // Only when the history changed: see _persisted_truncations.
    const auto& truncations = _raft_commitlog.truncations();
    const bool rewrite_truncations = truncations != _persisted_truncations;
    auto descriptor = make_descriptor_mutation(record.max_index, record.max_term(), _snapshot_config,
            _last_row_timestamp, rewrite_truncations);

    auto& cf = _db.find_column_family(_raft_groups_table_id);
    // Cloned before the apply: apply() fails under memory pressure, and a clone in the
    // catch handler below allocates under the same pressure and loses the reference
    // for good. On the way out the spare is destroyed, undoing the clone.
    auto spare_pin = record.pin_table.clone(_raft_groups_table_id);
    try {
        // Synchronous and IO-free, straight into the raft_groups memtable.
        cf.apply(descriptor, std::move(record.pin_raft_groups));
    } catch (...) {
        // Put the spare back so the segment stays held, and leave the record for a
        // retry. cf.apply() takes the reference in memtable::update(), past the work
        // that throws, so the move-assign usually destroys a pin_raft_groups still held.
        record.pin_raft_groups = std::move(spare_pin);
        // Rate limited per group: pin_target_table_for_apply() and note_applied() both retry the
        // write, so sustained pressure reaches this line twice per applied command.
        rgslog.log(log_level::warn, _descriptor_write_rate_limit,
                "group_id={}: writing the descriptor for segment {} failed, the record "
                "stays for a retry: {}", _group_id, record.segment(), std::current_exception());
        throw;
    }
    // Only once the mutation has landed, so a failed release cannot record a
    // history the row never received.
    if (rewrite_truncations) {
        _persisted_truncations = truncations;
    }
    rgslog.debug("released record for group_id={}: segment={}, snapshot=({}, {}), truncations={}{}",
            _group_id, record.segment(), record.max_index, record.max_term(), truncations.size(),
            rewrite_truncations ? "" : " (unchanged, not rewritten)");
}

mutation raft_groups_storage::make_descriptor_mutation(raft::index_t idx, raft::term_t term,
        const raft::configuration& config, api::timestamp_type timestamp, bool rewrite_truncations) const {
    auto schema = db::system_keyspace::raft_groups();
    auto pk = partition_key::from_exploded(*schema, {
        short_type->decompose(int16_t(_shard)),
        timeuuid_type->decompose(_group_id.id),
    });
    mutation descriptor(schema, std::move(pk));
    // No clustering key: the whole row is one clustered row at the empty key.
    const auto ckey = clustering_key::make_empty();
    descriptor.set_clustered_cell(ckey, "snapshot_idx", data_value(int64_t(idx.value())), timestamp);
    descriptor.set_clustered_cell(ckey, "snapshot_term", data_value(int64_t(term.value())), timestamp);
    descriptor.set_clustered_cell(ckey, "snapshot_config", data_value(serialize_config(config)), timestamp);
    if (rewrite_truncations) {
        descriptor.set_clustered_cell(ckey, "truncations", serialize_truncations(_raft_commitlog.truncations()), timestamp);
    }
    descriptor.partition().clustered_row(*schema, ckey).apply(row_marker(timestamp));
    return descriptor;
}

future<raft_groups_storage::persisted_descriptor> raft_groups_storage::load_descriptor(
        cql3::query_processor& qp, raft::group_id gid, shard_id shard) {
    static const auto load_cql = format(
            "SELECT snapshot_idx, snapshot_term, snapshot_config, truncations, "
            "truncated_at, last_truncate_request_id, truncate_index, WRITETIME(truncate_index) AS written_at FROM system.{} "
            "WHERE shard = ? AND group_id = ? LIMIT 1",
            db::system_keyspace::RAFT_GROUPS);
    auto result = co_await qp.execute_internal(load_cql, {int16_t(shard), gid.id},
            cql3::query_processor::cache_internal::yes);
    persisted_descriptor ret;
    if (result->empty()) {
        co_return ret;
    }
    const auto& row = result->one();
    ret.exists = true;
    ret.idx = raft::index_t(row.get_or<int64_t>("snapshot_idx", 0));
    ret.term = raft::term_t(row.get_or<int64_t>("snapshot_term", 0));
    if (row.has("snapshot_config")) {
        ret.config = deserialize_config(row.get_blob_unfragmented("snapshot_config"));
    }
    if (row.has("truncations")) {
        ret.truncations = deserialize_truncations(row.get_view("truncations"));
    }
    ret.truncate.truncated_at = row.get_or<int64_t>("truncated_at", ret.truncate.truncated_at);
    ret.truncate.last_truncate_request_id = row.get_or<utils::UUID>("last_truncate_request_id", ret.truncate.last_truncate_request_id);
    ret.truncate.truncate_index = raft::index_t(row.get_or<int64_t>("truncate_index", ret.truncate.truncate_index.value()));
    ret.truncate.written_at = row.get_or<int64_t>("written_at", ret.truncate.written_at);
    co_return ret;
}

future<> raft_groups_storage::store_descriptor(cql3::query_processor& qp, raft::group_id gid, shard_id shard,
        raft::index_t idx, raft::term_t term, const raft::configuration& config,
        const std::vector<truncation_record>& truncations) {
    // Only advance: an earlier run or replay may have persisted a value at or beyond
    // this index. An equal index is a no-op even when replay computed truncation
    // records of its own. Replay derives those records from the segments it reads: a
    // crash before delete_segments() leaves the same segments to replay again, which
    // derives the same records. The boot deletes the segments before
    // groups_manager::start() starts any group. A crash during the deletion, or a
    // failed unlink, leaves a subset of them, which can derive fewer records
    // (SCYLLADB-5133). Index 0 is written anyway, so that a bootstrapped group's first
    // descriptor lands.
    const auto persisted = co_await load_descriptor(qp, gid, shard);
    if (persisted.exists
            && (persisted.idx > idx || (persisted.idx == idx && idx != raft::index_t{0}))) {
        co_return;
    }
    static const auto store_cql = format(
            "INSERT INTO system.{} (shard, group_id, snapshot_idx, snapshot_term, snapshot_config, truncations) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            db::system_keyspace::RAFT_GROUPS);
    co_await qp.execute_internal(store_cql,
            {int16_t(shard), gid.id, int64_t(idx.value()), int64_t(term.value()),
             data_value(serialize_config(config)), serialize_truncations(truncations)},
            cql3::query_processor::cache_internal::yes);
}

future<> raft_groups_storage::bootstrap(raft::configuration initial_configuation, bool nontrivial_snapshot) {
    // The one descriptor written by CQL: there is no record to release yet, and
    // no group running whose memtable mutation could carry it.
    const auto init_index = nontrivial_snapshot ? raft::index_t{1} : raft::index_t{0};
    _snapshot_config = std::move(initial_configuation);
    _commit_index = std::max(_commit_index, init_index);
    _apply_index = std::max(_apply_index, init_index);
    _descriptor_index = std::max(_descriptor_index, init_index);
    static const auto store_cql = format(
            "INSERT INTO system.{} (shard, group_id, snapshot_idx, snapshot_term, snapshot_config, truncations) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            db::system_keyspace::RAFT_GROUPS);
    // snapshot_idx being present is what marks the group as bootstrapped.
    co_await _qp.execute_internal(store_cql,
            {int16_t(_shard), _group_id.id, int64_t(init_index.value()), int64_t(0),
             data_value(serialize_config(_snapshot_config)),
             serialize_truncations({})},
            cql3::query_processor::cache_internal::yes);
}

} // namespace service::strong_consistency
