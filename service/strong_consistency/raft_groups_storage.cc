/*
 * Copyright (C) 2026-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
 */
#include "service/strong_consistency/raft_groups_storage.hh"

#include "cql3/untyped_result_set.hh"
#include "cql3/untyped_result_set_idl_utils.hh"
#include "db/system_keyspace.hh"
#include "dht/fixed_shard.hh"
#include "raft/raft.hh"
#include "replica/database.hh"
#include "utils/UUID.hh"
#include "utils/UUID_gen.hh"
#include "utils/log.hh"

#include "serializer.hh"
#include "idl/raft_storage.dist.hh"
#include "serializer_impl.hh"
#include "idl/raft_storage.dist.impl.hh"

#include "cql3/query_processor.hh"

#include <seastar/core/coroutine.hh>

namespace service::strong_consistency {

logging::logger rgslog("raft_groups_storage");

static thread_local api::timestamp_type last_raft_groups_row_timestamp = api::min_timestamp;

api::timestamp_type next_raft_groups_row_timestamp() {
    last_raft_groups_row_timestamp = std::max(api::new_timestamp(), last_raft_groups_row_timestamp + 1);
    return last_raft_groups_row_timestamp;
}

void seed_raft_groups_row_timestamp(const replica::database& db) {
    const auto& table = db.find_column_family(db::system_keyspace::raft_groups()->id());
    last_raft_groups_row_timestamp = std::max(last_raft_groups_row_timestamp, table.get_max_timestamp());
}

namespace {

// Serialize a raft::configuration for the system.raft_groups snapshot_config
// cell, using the IDL serializer the log entries' data variant already uses
// (idl/raft_storage.idl.hh).
bytes serialize_config(const raft::configuration& config) {
    bytes_ostream out;
    ser::serialize(out, config);
    return bytes(out.linearize());
}

} // namespace

raft_group_row::raft_group_row(raft::group_id gid, shard_id shard, persisted_group_state state)
    : _group_id(gid)
    , _key(partition_key::from_exploded(*db::system_keyspace::raft_groups(),
            {short_type->decompose(int16_t(shard)), timeuuid_type->decompose(gid.id)}))
    , _state(std::move(state))
{
}

void raft_group_row::set_vote(raft::term_t term, raft::server_id vote) {
    _state.vote_term = term;
    _state.vote = vote;
}

mutation raft_group_row::set_descriptor(raft::index_t idx, raft::term_t term, const raft::configuration* config) {
    _state.idx = idx;
    _state.term = term;
    if (config) {
        _state.config = *config;
    }

    auto schema = db::system_keyspace::raft_groups();
    mutation m(schema, _key);
    // No clustering key: the whole row is one clustered row at the empty key.
    const auto ckey = clustering_key::make_empty();
    const auto ts = next_raft_groups_row_timestamp();
    m.set_clustered_cell(ckey, "snapshot_idx", data_value(int64_t(idx.value())), ts);
    m.set_clustered_cell(ckey, "snapshot_term", data_value(int64_t(term.value())), ts);
    m.set_clustered_cell(ckey, "snapshot_config", data_value(serialize_config(_state.config)), ts);
    m.partition().clustered_row(*schema, ckey).apply(row_marker(ts));
    return m;
}

mutation raft_group_row::set_truncate(raft::index_t idx, const truncate_command& truncate) {
    _state.last_truncate_request_id = truncate.request_id;
    _state.truncate_index = idx;

    mutation m(db::system_keyspace::raft_groups(), _key);
    const auto ckey = clustering_key::make_empty();
    const auto ts = next_raft_groups_row_timestamp();
    m.set_clustered_cell(ckey, "last_truncate_request_id", data_value(truncate.request_id), ts);
    m.set_clustered_cell(ckey, "truncate_index", data_value(int64_t(idx.value())), ts);
    return m;
}

mutation raft_group_row::set_resize_marker(const resize_marker& marker) {
    mutation m(db::system_keyspace::raft_groups(), _key);
    const auto ckey = clustering_key::make_empty();
    const auto ts = next_raft_groups_row_timestamp();
    switch (marker.kind) {
    case resize_marker_kind::start_resize:
        _state.start_resize = true;
        m.set_clustered_cell(ckey, "start_resize", data_value(true), ts);
        break;
    case resize_marker_kind::end_resize:
        _state.end_resize_timestamp = marker.timestamp;
        m.set_clustered_cell(ckey, "end_resize", data_value(int64_t(marker.timestamp)), ts);
        break;
    }
    return m;
}

raft_groups_storage::raft_groups_storage(cql3::query_processor& qp, replica::database& db, raft::group_id gid,
        raft::server_id server_id, shard_id shard, db::commitlog& commit_log, table_id target_table_id,
        recovered_raft_log recovered, persisted_group_state state)
    : _server_id(std::move(server_id))
    , _row(gid, shard, std::move(state))
    , _qp(qp)
    , _db(db)
    , _raft_groups_table_id(db::system_keyspace::raft_groups()->id())
    , _raft_commitlog(gid, commit_log, target_table_id, _raft_groups_table_id, std::move(recovered))
    , _commit_index(_row.state().idx)
    , _apply_index(_row.state().idx)
{
    rgslog.trace("Creating raft_groups_storage for group_id={}, server_id={}, shard={}", gid, _server_id, shard);
    if (shard > std::numeric_limits<int16_t>::max()) {
        // The shard should fit in int16_t since that's the column type (smallint) we use in the Raft tables
        on_internal_error(rgslog, fmt::format("Shard value {} exceeds maximum allowed {}", shard, std::numeric_limits<int16_t>::max()));
    }
    _shard = static_cast<uint16_t>(shard);
}

future<> raft_groups_storage::store_term_and_vote(raft::term_t term, raft::server_id vote) {
    rgslog.debug("Raft group {} on shard {} stores term {} and vote {}.", _row.group_id(), _shard, term, vote);
    static const auto store_cql = format("INSERT INTO system.{} (shard, group_id, vote_term, vote) VALUES (?, ?, ?, ?) "
            "USING TIMESTAMP ?", db::system_keyspace::RAFT_GROUPS);
    co_await _qp.execute_internal(
        store_cql,
        {int16_t(_shard), _row.group_id().id, int64_t(term.value()), vote.id, next_raft_groups_row_timestamp()},
        cql3::query_processor::cache_internal::yes);
    _row.set_vote(term, vote);
}

future<std::pair<raft::term_t, raft::server_id>> raft_groups_storage::load_term_and_vote() {
    return make_ready_future<std::pair<raft::term_t, raft::server_id>>(_row.state().vote_term, _row.state().vote);
}

future<> raft_groups_storage::store_commit_idx(raft::index_t idx) {
    // No IO: the commit index reaches the row through the record releases, and
    // after a crash through the commit_idx in the batch headers.
    _commit_index = idx;
    maybe_release();
    return make_ready_future<>();
}

future<raft::index_t> raft_groups_storage::load_commit_idx() {
    // snapshot_idx is a safe commit index: a record is released only once every index it
    // covers is committed. snapshot_idx is usually behind what the group had committed
    // when it stopped.
    return make_ready_future<raft::index_t>(_row.state().idx);
}

future<> raft_groups_storage::erase_persisted_state(cql3::query_processor& qp, raft::group_id gid, shard_id shard) {
    // One row holds everything this shard persists about the group, so the erase is one
    // statement and cannot be left half done. Afterwards the group reads as never
    // bootstrapped, so start_raft_group() bootstraps it afresh if this shard ever hosts
    // it again. The tombstone takes the timestamp every other write to the row takes
    // (see next_raft_groups_row_timestamp()), so it is above all of the row's cells and
    // below whatever a later bootstrap writes.
    static const auto delete_group_cql = format("DELETE FROM system.{} USING TIMESTAMP ? WHERE shard = ? AND group_id = ?",
        db::system_keyspace::RAFT_GROUPS);
    co_await qp.execute_internal(delete_group_cql, {next_raft_groups_row_timestamp(), int16_t(shard), gid.id},
            cql3::query_processor::cache_internal::yes);

    rgslog.info("erase_persisted_state: erased the persisted raft state of group {} on shard {}", gid, shard);
}

future<raft::log_entries> raft_groups_storage::load_log() {
    return make_ready_future<raft::log_entries>(_raft_commitlog.load_log());
}

future<raft::snapshot_descriptor> raft_groups_storage::load_snapshot_descriptor() {
    return make_ready_future<raft::snapshot_descriptor>(raft::snapshot_descriptor{
        .idx = _row.state().idx,
        .term = _row.state().term,
        .config = _row.state().config,
        // Synthesized, not persisted: raft only checks that an id is set before
        // calling the state machine's load_snapshot(), a no-op here.
        .id = raft::snapshot_id(utils::make_random_uuid()),
    });
}

future<> raft_groups_storage::store_snapshot_descriptor(const raft::snapshot_descriptor& snap, size_t preserve_log_entries) {
    // Nothing to do: see the declaration.
    return make_ready_future<>();
}

future<> raft_groups_storage::store_log_entries(const std::vector<raft::log_entry_ptr>& entries) {
    return _raft_commitlog.store_log_entries(entries, _commit_index);
}

future<> raft_groups_storage::truncate_log(raft::index_t idx) {
    // Nothing to do: see the declaration.
    return make_ready_future<>();
}

future<> raft_groups_storage::abort() {
    return make_ready_future<>();
}

db::rp_handle raft_groups_storage::pin_target_table_for_apply(raft::index_t idx) {
    return _raft_commitlog.pin_target_table_for_apply(idx);
}

db::rp_handle raft_groups_storage::pin_raft_groups_for_apply(raft::index_t idx) {
    return _raft_commitlog.pin_raft_groups_for_apply(idx);
}

void raft_groups_storage::note_applied(raft::index_t idx) {
    _apply_index = std::max(_apply_index, idx);
    maybe_release();
}

void raft_groups_storage::release_all() {
    _raft_commitlog.release_all();
}

void raft_groups_storage::mark_segment_closed(db::replay_position pos) noexcept {
    _raft_commitlog.mark_segment_closed(pos);
    maybe_release();
}

void raft_groups_storage::maybe_release() noexcept {
    while (auto* record = _raft_commitlog.front_releasable(_commit_index, _apply_index)) {
        write_snapshot_descriptor(*record);
        _raft_commitlog.pop_released();
    }
}

void raft_groups_storage::write_snapshot_descriptor(segment_record& record) noexcept {
    // A record carrying no configuration of its own re-persists the current one:
    // the descriptor is written whole, and a group's membership stays known even
    // when the last segment held no configuration entry.
    const auto m = _row.set_descriptor(record.max_index, record.max_term(), record.last_conf());

    // Read before the apply below, which empties record.ref.
    const auto segment = record.segment();
    // Synchronous and IO-free, straight into the raft_groups memtable, whose flush
    // frees the reference.
    _db.find_column_family(_raft_groups_table_id).apply(m, std::move(record.ref));
    rgslog.debug("released record for group_id={}: segment={}, snapshot=({}, {})",
            _row.group_id(), segment, record.max_index, record.max_term());
}

// The columns parse_row() reads.
static constexpr std::string_view persisted_state_columns =
        "group_id, vote_term, vote, snapshot_idx, snapshot_term, snapshot_config, start_resize, end_resize, "
        "last_truncate_request_id, truncate_index";

static persisted_group_state parse_row(raft::group_id gid, const cql3::untyped_result_set_row& row) {
    // The bootstrap creates the row, and the erase removes all of it. To read a row without a
    // descriptor as a group to bootstrap would forget its vote, and the replica could then
    // vote twice in one term.
    if (!row.has("snapshot_idx")) {
        on_internal_error(rgslog, fmt::format("the row of raft group {} in system.{} has no snapshot descriptor",
                gid, db::system_keyspace::RAFT_GROUPS));
    }
    persisted_group_state ret;
    ret.vote_term = raft::term_t(row.get_or<int64_t>("vote_term", ret.vote_term.value()));
    ret.vote = raft::server_id(row.get_or<utils::UUID>("vote", ret.vote.id));
    ret.idx = raft::index_t(row.get_as<int64_t>("snapshot_idx"));
    ret.term = raft::term_t(row.get_or<int64_t>("snapshot_term", 0));
    if (row.has("snapshot_config")) {
        ret.config = cql3::ser::deserialize_blob_as<raft::configuration>(row, "snapshot_config");
    }
    ret.last_truncate_request_id = row.get_or<utils::UUID>("last_truncate_request_id", ret.last_truncate_request_id);
    ret.truncate_index = raft::index_t(row.get_or<int64_t>("truncate_index", ret.truncate_index.value()));
    ret.start_resize = row.has("start_resize");
    ret.end_resize_timestamp = row.get_opt<api::timestamp_type>("end_resize");
    return ret;
}

future<persisted_group_states> raft_groups_storage::load_persisted_states(cql3::query_processor& qp, shard_id shard) {
    // The high bits of a token are the shard, so the rows of a shard are one token range, and
    // the query reads it on that shard alone. `shard = ?` restricts only a part of the partition
    // key: the query would read the rows of all the shards and filter them.
    static const auto load_cql = format(
            "SELECT {} FROM system.{} WHERE token(shard, group_id) >= ? AND token(shard, group_id) <= ?",
            persisted_state_columns, db::system_keyspace::RAFT_GROUPS);
    using partitioner = dht::fixed_shard_partitioner;
    persisted_group_states ret;
    co_await qp.query_internal(load_cql, db::consistency_level::ONE,
            {partitioner::token_for_shard(shard, 0).raw(), partitioner::token_for_shard(shard, partitioner::hash_mask).raw()},
            cql3::query_processor::default_internal_page_size,
            [&ret] (const cql3::untyped_result_set_row& row) {
                const auto gid = raft::group_id{row.get_as<utils::UUID>("group_id")};
                ret.emplace(gid, parse_row(gid, row));
                return make_ready_future<stop_iteration>(stop_iteration::no);
            });
    co_return ret;
}

future<std::optional<persisted_group_state>> raft_groups_storage::load_persisted_state(
        cql3::query_processor& qp, raft::group_id gid, shard_id shard) {
    static const auto load_cql = format("SELECT {} FROM system.{} WHERE shard = ? AND group_id = ?",
            persisted_state_columns, db::system_keyspace::RAFT_GROUPS);
    const auto result = co_await qp.execute_internal(load_cql, {int16_t(shard), gid.id},
            cql3::query_processor::cache_internal::yes);
    if (result->empty()) {
        co_return std::nullopt;
    }
    co_return parse_row(gid, result->one());
}

future<> raft_groups_storage::store_descriptor(cql3::query_processor& qp, raft::group_id gid, shard_id shard,
        raft::index_t idx, raft::term_t term, const raft::configuration& config) {
    static const auto store_cql = format(
            "INSERT INTO system.{} (shard, group_id, snapshot_idx, snapshot_term, snapshot_config) "
            "VALUES (?, ?, ?, ?, ?) USING TIMESTAMP ?",
            db::system_keyspace::RAFT_GROUPS);
    co_await qp.execute_internal(store_cql,
            {int16_t(shard), gid.id, int64_t(idx.value()), int64_t(term.value()),
             data_value(serialize_config(config)), next_raft_groups_row_timestamp()},
            cql3::query_processor::cache_internal::yes);
}

future<persisted_group_state> raft_groups_storage::bootstrap(cql3::query_processor& qp, raft::group_id gid, shard_id shard,
        raft::configuration initial_configuration) {
    persisted_group_state ret{.config = std::move(initial_configuration)};
    // Written by CQL: there is no record to release yet, and no group running
    // whose memtable mutation could carry the descriptor.
    co_await store_descriptor(qp, gid, shard, ret.idx, ret.term, ret.config);
    co_return ret;
}

} // namespace service::strong_consistency
